//! Bookmark formats.
//!
//! **Scan / query** — `{ "total_segments": N, "segments": { "<i>": {"after": <typed key>} | "done" } }`.
//! Mid-run pages carry the cumulative per-segment `LastEvaluatedKey`
//! cursors, so a crash resumes each segment where it stopped. The final page
//! carries an empty map, so the next run re-reads the table from the start (a
//! scan is a snapshot, not an incremental feed).
//!
//! **Streams** — `{ "stream_arn": "…", "shards": { "<shard>": "<seq>" }, "finished": [ … ] }`.
//! Every page carries the cumulative map. An empty sequence string marks a
//! shard that was opened but yielded nothing yet (resumes from its trim
//! horizon, never skipping). `finished` lists closed shards fully drained.
//! `verified_at` holds, for each such empty shard, the unix time it was last
//! known to hold nothing unread (opened, or read to its end at the trim
//! horizon), so a resume after the 24 h retention is reported as a gap.

use crate::config::ReadMode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Where one scan segment (or the single query cursor) stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentCursor {
    /// Resume after this `LastEvaluatedKey` (DynamoDB typed JSON).
    After(Value),
    /// Segment fully read.
    Done,
}

/// Scan / query bookmark.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanBookmark {
    /// `TotalSegments` the cursors belong to.
    #[serde(default)]
    pub total_segments: u32,
    /// Segment index → cursor.
    #[serde(default)]
    pub segments: BTreeMap<u32, SegmentCursor>,
    /// Fingerprint of the request the cursors belong to (`request_fingerprint`).
    /// A cursor only means something for the request that produced it: after the
    /// filter, index, key condition, projection or direction changes, resuming
    /// at it would skip rows. Absent on a bookmark written before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<String>,
}

impl ScanBookmark {
    /// Parse; malformed values are treated as absent (a fresh scan is
    /// at-least-once-safe).
    pub fn from_value(v: &Value) -> Self {
        serde_json::from_value(v.clone()).unwrap_or_default()
    }

    /// Serialize.
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// The value [`to_value`](Self::to_value) gives for a bookmark whose
    /// `segments` are already serialized (`segments` is in segment order, so
    /// the JSON is identical). A scan keeps each segment's JSON and re-renders
    /// only the segments that delivered since the last page.
    pub fn value_of_parts(
        total_segments: u32,
        segments: &BTreeMap<u32, Value>,
        request: Option<&str>,
    ) -> Value {
        let mut map = serde_json::Map::new();
        map.insert("total_segments".into(), Value::from(total_segments));
        map.insert(
            "segments".into(),
            Value::Object(
                segments
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.clone()))
                    .collect(),
            ),
        );
        if let Some(r) = request {
            map.insert("request".into(), Value::String(r.to_string()));
        }
        Value::Object(map)
    }

    /// [`for_total`](Self::for_total) that also requires the cursors to belong to
    /// the same request. A different request, or a bookmark with cursors but no
    /// fingerprint (written before it existed), restarts the scan: it re-reads
    /// everything, which at-least-once delivery tolerates, instead of skipping
    /// rows the changed request would have returned.
    pub fn for_request(&self, total: u32, fingerprint: &str) -> BTreeMap<u32, SegmentCursor> {
        if self.segments.is_empty() {
            return BTreeMap::new();
        }
        match self.request.as_deref() {
            Some(f) if f == fingerprint => self.for_total(total),
            Some(_) => {
                tracing::warn!(
                    "dynamodb: scan bookmark was taken with a different request (filter, index, \
                     key condition, projection, direction or consistency changed); \
                     restarting the scan"
                );
                BTreeMap::new()
            }
            None => {
                tracing::warn!(
                    "dynamodb: scan bookmark carries no request fingerprint (written by an \
                     earlier release); restarting the scan once"
                );
                BTreeMap::new()
            }
        }
    }

    /// The cursors to resume with for a scan of `total` segments. Cursors from
    /// a different segment count are unusable and dropped (fresh scan).
    pub fn for_total(&self, total: u32) -> BTreeMap<u32, SegmentCursor> {
        if self.total_segments == total {
            self.segments.clone()
        } else {
            if !self.segments.is_empty() {
                tracing::warn!(
                    bookmarked = self.total_segments,
                    configured = total,
                    "dynamodb: scan bookmark was taken with a different segment count; \
                     restarting the scan"
                );
            }
            BTreeMap::new()
        }
    }
}

/// A stable FNV-1a fingerprint of the request-defining fields of a scan or
/// query: mode, table, index, key condition, filter, projection, expression
/// names and values, direction and consistency. Not included: `page_limit`,
/// `max_concurrency`, `batch_size` (they do not change which rows are read)
/// and the segment count (its own bookmark field). Pure.
pub fn request_fingerprint(config: &crate::config::DynamoDbSourceConfig) -> String {
    let canonical = serde_json::json!([
        config.mode.as_str(),
        config.table_name,
        config.index_name,
        config.key_condition_expression,
        config.filter_expression,
        config.projection,
        config.expression_attribute_names,
        config.expression_attribute_values,
        config.scan_index_forward,
        config.consistent_read,
    ])
    .to_string();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in canonical.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Streams bookmark.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamBookmark {
    /// Stream the positions belong to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_arn: Option<String>,
    /// Shard id → last emitted sequence number (`""` = opened, nothing read).
    #[serde(default)]
    pub shards: BTreeMap<String, String>,
    /// Closed shards fully drained.
    #[serde(default)]
    pub finished: BTreeSet<String>,
    /// Empty-position shard → unix seconds it was last known to hold nothing unread.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub verified_at: BTreeMap<String, i64>,
}

/// Seconds since the unix epoch.
pub(crate) fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl StreamBookmark {
    /// Parse; malformed values are treated as absent.
    pub fn from_value(v: &Value) -> Self {
        serde_json::from_value(v.clone()).unwrap_or_default()
    }

    /// Parse a stored bookmark; `null` is absent, anything unparseable is an
    /// error so a stream never silently restarts at `start_position`. A field
    /// a streams bookmark never carries (a scan bookmark's `segments`, say) is
    /// refused too: every known field is optional, so such an object would
    /// otherwise read as an empty bookmark.
    pub fn parse(v: &Value) -> Result<Self, faucet_core::FaucetError> {
        if v.is_null() {
            return Ok(Self::default());
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)] // only its field set is used
        struct Fields {
            #[serde(default)]
            stream_arn: Option<Value>,
            #[serde(default)]
            shards: Option<Value>,
            #[serde(default)]
            finished: Option<Value>,
            #[serde(default)]
            verified_at: Option<Value>,
        }
        serde_json::from_value::<Fields>(v.clone())
            .and_then(|_| serde_json::from_value(v.clone()))
            .map_err(|e| {
                faucet_core::FaucetError::State(format!(
                    "dynamodb: the stored streams bookmark cannot be read ({e}); fix or delete \
                 the state entry so the read does not restart at start_position"
                ))
            })
    }

    /// Serialize.
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Whether this bookmark records any progress.
    pub fn is_empty(&self) -> bool {
        self.shards.is_empty() && self.finished.is_empty()
    }

    /// Record that a shard was opened (keeps an existing position).
    pub fn open(&mut self, shard: &str) {
        self.open_at(shard, unix_now());
    }

    /// [`open`](Self::open) at an explicit time.
    pub fn open_at(&mut self, shard: &str, now: i64) {
        let seq = self.shards.entry(shard.to_string()).or_default();
        if seq.is_empty() {
            self.verified_at.entry(shard.to_string()).or_insert(now);
        }
    }

    /// An empty-position shard was read to its end: nothing retained is unread.
    pub fn verify_empty(&mut self, shard: &str, now: i64) {
        if self.shards.get(shard).is_some_and(String::is_empty) {
            self.verified_at.insert(shard.to_string(), now);
        }
    }

    /// Record a shard's newest emitted sequence.
    pub fn advance(&mut self, shard: &str, sequence: &str) {
        self.shards.insert(shard.to_string(), sequence.to_string());
        self.verified_at.remove(shard);
    }

    /// Record a closed shard as fully drained.
    pub fn finish(&mut self, shard: &str) {
        self.shards.remove(shard);
        self.verified_at.remove(shard);
        self.finished.insert(shard.to_string());
    }

    /// Drop finished entries no longer needed: keep a finished shard while it
    /// still exists or is the parent of one that does.
    pub fn prune_finished(&mut self, existing: &BTreeSet<String>, parents: &BTreeSet<String>) {
        self.finished
            .retain(|s| existing.contains(s) || parents.contains(s));
    }
}

/// The source's stable state key for a mode.
pub fn state_key(mode: ReadMode, table: &str) -> String {
    match mode {
        ReadMode::Streams => format!("dynamodb-streams:{table}"),
        ReadMode::Scan | ReadMode::Query => format!("dynamodb:{table}"),
    }
}

#[cfg(test)]
mod tests {
    /// CDC-L8: the incrementally kept segment JSON renders the same bookmark
    /// bytes as serializing the whole struct (frozen shape, three segments,
    /// numeric order across a two-digit index).
    #[test]
    fn parts_bookmark_is_byte_identical_to_the_struct() {
        let mut segments = BTreeMap::new();
        segments.insert(
            0,
            SegmentCursor::After(serde_json::json!({"pk": {"S": "a"}})),
        );
        segments.insert(2, SegmentCursor::Done);
        segments.insert(
            10,
            SegmentCursor::After(serde_json::json!({"pk": {"N": "7"}})),
        );
        for request in [Some("abc".to_string()), None] {
            let whole = ScanBookmark {
                total_segments: 11,
                segments: segments.clone(),
                request: request.clone(),
            };
            let parts: BTreeMap<u32, Value> = segments
                .iter()
                .map(|(k, v)| (*k, serde_json::to_value(v).unwrap()))
                .collect();
            let built = ScanBookmark::value_of_parts(11, &parts, request.as_deref());
            assert_eq!(built.to_string(), whole.to_value().to_string());
            assert_eq!(ScanBookmark::from_value(&built), whole);
        }
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn scan_bookmark_round_trips() {
        let mut b = ScanBookmark {
            request: None,
            total_segments: 2,
            ..Default::default()
        };
        b.segments
            .insert(0, SegmentCursor::After(json!({"pk": {"S": "a"}})));
        b.segments.insert(1, SegmentCursor::Done);
        let v = b.to_value();
        assert_eq!(v["segments"]["1"], "done");
        assert_eq!(v["segments"]["0"]["after"]["pk"]["S"], "a");
        assert_eq!(ScanBookmark::from_value(&v), b);
        assert_eq!(b.for_total(2).len(), 2);
        assert!(b.for_total(4).is_empty());
        assert!(ScanBookmark::default().for_total(3).is_empty());
        assert_eq!(
            ScanBookmark::from_value(&json!("x")),
            ScanBookmark::default()
        );
    }

    #[test]
    fn stream_bookmark_tracks_positions() {
        let mut b = StreamBookmark::default();
        assert!(b.is_empty());
        b.open("s1");
        assert_eq!(b.shards["s1"], "");
        b.advance("s1", "100");
        b.open("s1");
        assert_eq!(b.shards["s1"], "100", "open keeps a position");
        b.finish("s1");
        assert!(b.shards.is_empty() && b.finished.contains("s1"));
        assert!(!b.is_empty());
        b.finish("old");
        b.finish("parent");
        let existing: BTreeSet<String> = ["s1".to_string()].into();
        let parents: BTreeSet<String> = ["parent".to_string()].into();
        b.prune_finished(&existing, &parents);
        assert_eq!(
            b.finished.iter().cloned().collect::<Vec<_>>(),
            vec!["parent", "s1"]
        );
        b.stream_arn = Some("arn:x".into());
        let v = b.to_value();
        assert_eq!(StreamBookmark::from_value(&v), b);
        assert_eq!(
            StreamBookmark::from_value(&json!(3)),
            StreamBookmark::default()
        );
        assert_eq!(
            StreamBookmark::parse(&Value::Null).unwrap(),
            StreamBookmark::default()
        );
        assert_eq!(StreamBookmark::parse(&v).unwrap(), b);
        assert!(StreamBookmark::parse(&json!(3)).is_err());
        let scan = json!({"total_segments": 4, "segments": {"0": {"id": {"S": "a"}}}});
        let err = StreamBookmark::parse(&scan).unwrap_err().to_string();
        assert!(err.contains("unknown field"), "{err}");
        assert_eq!(
            StreamBookmark::parse(&json!({})).unwrap(),
            StreamBookmark::default()
        );
    }

    #[test]
    fn empty_shards_carry_their_verification_time() {
        let mut b = StreamBookmark::default();
        b.open_at("s1", 100);
        b.open_at("s1", 200);
        assert_eq!(b.verified_at["s1"], 100, "re-opening keeps the first time");
        b.verify_empty("s1", 300);
        assert_eq!(b.verified_at["s1"], 300);
        b.verify_empty("unknown", 300);
        assert!(!b.verified_at.contains_key("unknown"));
        let v = b.to_value();
        assert_eq!(v["verified_at"]["s1"], 300);
        assert_eq!(StreamBookmark::from_value(&v), b);
        b.advance("s1", "7");
        assert!(b.verified_at.is_empty());
        b.open_at("s1", 400);
        assert!(b.verified_at.is_empty(), "a positioned shard needs no time");
        b.verify_empty("s1", 500);
        assert!(b.verified_at.is_empty());
        b.open_at("s2", 1);
        b.finish("s2");
        assert!(b.verified_at.is_empty());
        assert!(
            StreamBookmark::default()
                .to_value()
                .get("verified_at")
                .is_none()
        );
    }

    #[test]
    fn state_keys_are_valid() {
        for mode in [ReadMode::Scan, ReadMode::Query, ReadMode::Streams] {
            faucet_core::state::validate_state_key(&state_key(mode, "orders")).unwrap();
        }
        assert_eq!(state_key(ReadMode::Streams, "t"), "dynamodb-streams:t");
        assert_eq!(state_key(ReadMode::Query, "t"), "dynamodb:t");
    }

    #[test]
    fn the_request_fingerprint_is_stable_and_sensitive_to_the_request() {
        use crate::config::DynamoDbSourceConfig;
        let base = DynamoDbSourceConfig::new("t");
        let f = request_fingerprint(&base);
        assert_eq!(f, request_fingerprint(&DynamoDbSourceConfig::new("t")));
        let changed = |edit: &dyn Fn(&mut DynamoDbSourceConfig)| {
            let mut c = DynamoDbSourceConfig::new("t");
            edit(&mut c);
            request_fingerprint(&c)
        };
        for fp in [
            changed(&|c| c.filter_expression = Some("a > :v".into())),
            changed(&|c| c.index_name = Some("gsi".into())),
            changed(&|c| c.key_condition_expression = Some("pk = :p".into())),
            changed(&|c| c.projection = Some("a".into())),
            changed(&|c| {
                c.expression_attribute_values.insert(":v".into(), json!(1));
            }),
            changed(&|c| {
                c.expression_attribute_names.insert("#n".into(), "n".into());
            }),
            changed(&|c| c.scan_index_forward = !c.scan_index_forward),
            changed(&|c| c.consistent_read = !c.consistent_read),
            changed(&|c| c.table_name = "u".into()),
        ] {
            assert_ne!(fp, f);
        }
        // Not part of the request.
        assert_eq!(changed(&|c| c.page_limit = Some(5)), f);
        assert_eq!(changed(&|c| c.max_concurrency = 3), f);
        assert_eq!(changed(&|c| c.batch_size = 7), f);
    }

    #[test]
    fn cursors_resume_only_for_the_request_that_wrote_them() {
        let mut b = ScanBookmark {
            total_segments: 2,
            request: Some("abc".into()),
            ..Default::default()
        };
        b.segments.insert(0, SegmentCursor::Done);
        b.segments
            .insert(1, SegmentCursor::After(json!({"pk": {"S": "x"}})));
        assert_eq!(b.for_request(2, "abc").len(), 2);
        assert!(b.for_request(2, "other").is_empty(), "request changed");
        assert!(b.for_request(4, "abc").is_empty(), "segment count changed");
        b.request = None;
        assert!(
            b.for_request(2, "abc").is_empty(),
            "a legacy bookmark restarts once"
        );
        assert!(ScanBookmark::default().for_request(2, "abc").is_empty());
        // The fingerprint survives a round trip and is absent when unset.
        b.request = Some("abc".into());
        assert_eq!(ScanBookmark::from_value(&b.to_value()), b);
        assert!(ScanBookmark::default().to_value().get("request").is_none());
    }
}
