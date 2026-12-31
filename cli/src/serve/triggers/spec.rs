//! Serde config types for the `--triggers` file. Pure data + `JsonSchema`; no IO.
//! Validation lives in `compiled.rs`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Top-level `--triggers` document.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TriggersFile {
    /// Schema version; must be `1`.
    pub version: u32,
    /// The triggers to run. Each is supervised independently: one watcher
    /// erroring backs off and marks itself unhealthy without stopping the rest.
    pub triggers: Vec<TriggerSpec>,
}

/// One configured trigger.
// Note: `deny_unknown_fields` is intentionally absent here — serde does not
// support it on structs that contain a `#[serde(flatten)]` field. Unknown fields
// are instead rejected at load time by [`unknown_trigger_fields`] (see #232),
// which diffs the raw document against this type's re-serialization.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TriggerSpec {
    /// Unique name; used in metrics, idempotency keys, and the webhook path.
    pub name: String,
    /// Spawn this trigger? Default `true`.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// The pipeline to enqueue when the trigger fires (path string or inline
    /// doc). Exactly one of `config` and `template`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-faucet-opaque" = "pipeline config file path or inline pipeline config document"))]
    pub config: Option<PipelineRef>,
    /// A registered template to trigger instead of a config (needs the
    /// `templates` feature).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<TemplateTrigger>,
    /// Fan the fire out across tenants (#709): `all`, or a list of tenant ids.
    /// Each tenant gets its own run, as that tenant (needs the `tenants`
    /// feature).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenants: Option<crate::serve::history::tenants::TenantSelector>,
    /// Optional run-shaping.
    #[serde(default)]
    pub run: RunTemplate,
    /// Type-specific settings.
    #[serde(flatten)]
    pub kind: TriggerKind,
}

/// A pipeline reference: a path to a config file, OR an inline config document.
/// Untagged so YAML `config: ./x.yaml` and `config: { pipeline: … }` both parse.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum PipelineRef {
    Path(String),
    Inline(serde_json::Value),
}

/// Trigger type + its settings. Internally-tagged on `type` — variant fields
/// sit flat alongside `type` in the serialized form.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TriggerKind {
    /// Fires when new objects appear under an object-store prefix, found by
    /// listing the prefix on an interval.
    ObjectArrival {
        /// The bucket and prefix to watch.
        store: StoreSpec,
        /// Seconds between listings of the prefix. Default 30.
        #[serde(default = "default_poll_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_interval_secs: u64,
        /// Whether each new object starts its own run (`per_object`, the
        /// default) or all objects found by one poll start one run (`batch`).
        #[serde(default)]
        mode: ArrivalMode,
        /// Whether objects already under the prefix when the trigger first
        /// starts are fired (`beginning`) or only later ones (`now`, the
        /// default).
        #[serde(default)]
        start_at: StartAt,
        /// How far behind the newest fired object a newly listed object is
        /// still fired. Object stores list an object only once it is
        /// complete, with the time it started (a multipart upload) or an
        /// earlier write time, so it can appear after newer objects already
        /// fired; every object within this window is remembered and fired
        /// once. Default: 86400 (24 hours).
        #[serde(default = "default_lookback_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        lookback_secs: u64,
        /// Longest one poll (listing the prefix and firing what is new) may
        /// take before it counts as failed. Default: no limit on the whole
        /// poll, but each listing page must arrive within
        /// `max(poll_interval_secs, 60)` seconds and the whole listing must
        /// finish within `max(poll_interval_secs, 60, 600)` seconds, so a
        /// stalled or endless listing fails while a long listing of a large
        /// prefix keeps going.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_timeout_secs: Option<u64>,
        /// Most new objects one poll holds in memory. In `per_object` mode
        /// the oldest this many fire and the rest are found again, oldest
        /// first, by the following polls (default 10,000). In `batch` mode
        /// one run must cover every new object, so a poll that finds more
        /// fails with an error naming this setting instead of firing part
        /// of the batch (default 1,000,000).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_objects_per_poll: Option<u64>,
    },
    /// Fires on an HTTP request to `/v1/triggers/{name}` on the server.
    Webhook {
        /// HTTP methods the endpoint accepts. Default `[POST]`; must not be
        /// empty.
        #[serde(default = "default_webhook_methods")]
        methods: Vec<String>,
        /// Header whose value is used as the idempotency key (else per-request UUID).
        #[serde(default)]
        dedupe_header: Option<String>,
        /// Leading-edge debounce window in seconds: coalesce fires that arrive
        /// within this many seconds of the last accepted fire. Default 0 (off).
        #[serde(default)]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        debounce_secs: u64,
        /// Request `Content-Type`s the endpoint accepts (media type, without
        /// parameters). Default `[application/json, application/*+json]`;
        /// `type/*` accepts any subtype, `type/*+suffix` any subtype ending in
        /// `+suffix`, and `*` anything. A form-encoded request, or one
        /// without a `Content-Type` that has a body, is refused unless listed.
        #[serde(default = "default_webhook_content_types")]
        content_types: Vec<String>,
    },
    /// Fires once each time a queue's depth rises to the threshold, and not
    /// again until the depth has dropped below it.
    QueueDepth {
        /// The queue whose depth is read.
        queue: QueueSpec,
        /// Depth (messages waiting, or consumer-group lag) at which the
        /// trigger fires. Default 1.
        #[serde(default = "default_threshold")]
        threshold: u64,
        /// Seconds between depth readings. Default 30.
        #[serde(default = "default_poll_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_interval_secs: u64,
        /// Longest one poll (reading the depth and firing) may take before it
        /// counts as failed. Default: `max(poll_interval_secs, 60)`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_timeout_secs: Option<u64>,
    },
    /// Fires when the datasets it watches have been written by completed
    /// runs: one run per update (`wait_for: any`) or one run once every
    /// dataset has an update (`wait_for: all`), after the updates have gone
    /// quiet. The runs it watches are this server's own, recorded in the
    /// run history, so it needs no connection to the datasets.
    DatasetUpdated {
        /// The datasets to watch, each a catalog dataset id (16 hex
        /// characters) or the URI in the form the catalog lists it (hashed
        /// as written; a `${now.*}` path is not folded, so use the id or the
        /// token form the catalog shows). Must not be empty or repeat a
        /// dataset.
        datasets: Vec<String>,
        /// Whether one updated dataset starts a run (`any`) or every watched
        /// dataset must have an update first (`all`, the default).
        #[serde(default)]
        wait_for: WaitFor,
        /// With `wait_for: all`, how recent each dataset's update must be.
        /// Default: 86400 (24 hours).
        #[serde(default = "default_within_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        within_secs: u64,
        /// Wait until the updates have stopped for this long before firing,
        /// so a burst of updates starts one run. Default: 60.
        #[serde(default = "default_quiet_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        quiet_secs: u64,
        /// Never wait longer than this after the first pending update, even
        /// when updates keep arriving. Default: 10 times `quiet_secs`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        max_wait_secs: Option<u64>,
        /// An update that wrote fewer records than this does not count.
        /// Default 1; 0 lets a run that wrote nothing new fire.
        #[serde(default = "default_min_records")]
        min_records: u64,
        /// An update whose run sent more rows than this to the dead-letter
        /// queue does not count. Default 0.
        #[serde(default)]
        max_quarantined: u64,
        /// Count only updates of runs that ended `completed` (the default).
        /// With `false`, an invocation that committed its write counts even
        /// when a sibling row of its run failed.
        #[serde(default = "default_true")]
        require_completed_run: bool,
        /// Refuse a fire that would be this many `dataset_updated` hops
        /// downstream of the first run in a chain, which stops a loop.
        /// Default 8.
        #[serde(default = "default_max_chain_depth")]
        max_chain_depth: u32,
        /// Whether updates recorded before the trigger first starts are
        /// fired (`beginning`) or only later ones (`now`, the default).
        #[serde(default)]
        start_at: StartAt,
        /// Seconds between checks of the run history. Default 15.
        #[serde(default = "default_dataset_poll_secs")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_interval_secs: u64,
        /// Longest one check may take before it counts as failed. Default:
        /// `max(poll_interval_secs, 60)`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-unit" = "seconds"))]
        poll_timeout_secs: Option<u64>,
    },
}

/// Whether one updated dataset fires a `dataset_updated` trigger, or all of
/// them must be updated first.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WaitFor {
    /// Fire once every watched dataset has an update.
    #[default]
    All,
    /// Fire for the datasets that have an update, without waiting for the
    /// rest.
    Any,
}

/// The error for a `type: schedule` entry: cron schedules are their own
/// feature now (#1044), defined in `faucet serve --schedules <file>` or
/// through `/v1/schedules`.
pub fn schedule_moved(trigger: &str) -> String {
    format!(
        "triggers: '{trigger}' has `type: schedule`, which triggers no longer support — cron \
         schedules moved to `faucet serve --schedules <file>` (or the console's Schedules page / \
         `POST /v1/schedules`), and run a registered template; see `faucet schema schedules`"
    )
}

/// The first trigger in a raw triggers document whose `type` is `schedule`.
pub fn schedule_entry(raw: &serde_json::Value) -> Option<String> {
    raw.get("triggers")?
        .as_array()?
        .iter()
        .enumerate()
        .find(|(_, t)| t.get("type").and_then(|v| v.as_str()) == Some("schedule"))
        .map(|(i, t)| {
            t.get("name")
                .and_then(|n| n.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| format!("#{i}"))
        })
}

/// A registered template a trigger runs (`template:` on a trigger).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TemplateTrigger {
    /// Template id.
    pub id: String,
    /// Version: a number or a channel. Default `stable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Values for the template's `params:`. String values may use
    /// `${trigger.*}` tokens.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(extend("x-faucet-opaque" = "template parameter value of any JSON type"))]
    pub params: BTreeMap<String, serde_json::Value>,
    /// For a source template: the sink template to compose in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<String>,
    /// Version of the sink template: a number or a channel. Default `stable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_version: Option<String>,
    /// A registered deployment overlay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<String>,
    /// Version of the deployment overlay: a number or a channel. Default
    /// `stable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_version: Option<String>,
    /// Run the template even when the resolved version's tests are not
    /// `passing` (#856). Each such run is labelled and audited.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_untested: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ArrivalMode {
    #[default]
    PerObject,
    Batch,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StartAt {
    #[default]
    Now,
    Beginning,
}

/// Object-store connection for `object_arrival`. Internally-tagged on `type`;
/// variant fields sit flat alongside `type`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StoreSpec {
    /// An S3 bucket, or one on an S3-compatible store.
    S3 {
        /// Bucket name.
        bucket: String,
        /// Only objects whose key starts with this prefix are watched.
        /// Default: the whole bucket.
        #[serde(default)]
        prefix: Option<String>,
        /// AWS region of the bucket. Default: the region the environment
        /// configures.
        #[serde(default)]
        region: Option<String>,
        /// Endpoint URL of an S3-compatible store, used in place of the AWS
        /// endpoint; plain HTTP is allowed for it.
        #[serde(default)]
        #[schemars(extend("x-faucet-format" = "uri"))]
        endpoint: Option<String>,
    },
    /// A Google Cloud Storage bucket.
    Gcs {
        /// Bucket name.
        bucket: String,
        /// Only objects whose name starts with this prefix are watched.
        /// Default: the whole bucket.
        #[serde(default)]
        prefix: Option<String>,
    },
}

/// Queue connection for `queue_depth`. Internally-tagged on `type`;
/// variant fields sit flat alongside `type`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QueueSpec {
    /// A Redis list or stream; the depth is its length.
    Redis {
        /// Redis connection URL (`redis://` or `rediss://`).
        #[schemars(extend("x-faucet-format" = "uri"))]
        url: String,
        /// Key of the list or stream.
        key: String,
        /// Whether the key holds a `list` (the default) or a `stream`.
        #[serde(default)]
        kind: RedisQueueKind,
    },
    /// A Kafka topic; the depth is a consumer group's lag summed over the
    /// topic's partitions.
    Kafka {
        /// Bootstrap servers, comma-separated `host:port`.
        #[schemars(extend("x-faucet-format" = "host"))]
        brokers: String,
        /// Topic whose lag is measured.
        topic: String,
        /// Consumer group whose committed offsets the lag is measured from.
        group: String,
    },
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RedisQueueKind {
    #[default]
    List,
    Stream,
}

/// Optional run-shaping applied to the enqueued run.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunTemplate {
    /// Run name template; `{field}` tokens resolve from trigger fields
    /// (`name`, `type`, `object_key`, `bucket`, `queue`, `depth`).
    #[serde(default)]
    pub name: Option<String>,
    /// Static labels merged with the auto-derived trigger labels.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Per-run timeout in seconds.
    #[serde(default)]
    #[schemars(extend("x-faucet-unit" = "seconds"))]
    pub timeout_secs: Option<u64>,
    /// Run only some of the pipeline's (or template's) matrix rows (#741) —
    /// e.g. the cheap streams hourly and the heavy one nightly from two
    /// triggers over one template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<crate::select::SelectionRequest>,
    /// Completion dependencies between the fired run's rows / streams
    /// (#960), added to the pipeline's or template's own `depends_on:`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<crate::run_deps::RunDependencies>,
    /// The execution pool the fired runs go to (#957); wins over the
    /// pipeline's or template's `pool:`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
}

/// Detect fields in the raw triggers document that the typed parse silently
/// dropped. Returns `(trigger_label, dotted_field_path)` pairs — empty when the
/// document has no unknown fields.
///
/// This works around serde's inability to combine `#[serde(flatten)]` (carried
/// by `TriggerSpec.kind`) with `#[serde(deny_unknown_fields)]`: a misspelled
/// top-level trigger field such as `debounce_sec` (for `debounce_secs`) would
/// otherwise deserialize to its default with no error. We round-trip each parsed
/// `TriggerSpec` back to JSON and report any raw key absent from that
/// serialization, so the allow-list is derived from the types themselves and can
/// never drift. Nested objects (`store`, `queue`, `run`) are checked too; the
/// opaque inline pipeline `config:` sub-document is deliberately not descended
/// into (its keys belong to a full pipeline config validated elsewhere).
pub fn unknown_trigger_fields(
    raw: &serde_json::Value,
    file: &TriggersFile,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let Some(raw_triggers) = raw.get("triggers").and_then(|v| v.as_array()) else {
        return out;
    };
    for (i, trigger) in file.triggers.iter().enumerate() {
        let Some(raw_trigger) = raw_triggers.get(i) else {
            continue;
        };
        let Ok(known) = serde_json::to_value(trigger) else {
            continue;
        };
        let label = if trigger.name.trim().is_empty() {
            format!("#{i}")
        } else {
            trigger.name.clone()
        };
        let mut fields = Vec::new();
        collect_unknown_keys(raw_trigger, &known, "", true, &mut fields);
        for f in fields {
            out.push((label.clone(), f));
        }
    }
    out
}

/// Recursively collect keys present in `raw` but absent from `known` (the typed
/// re-serialization). `at_trigger_root` suppresses descent into the opaque
/// `config:` sub-document at the trigger top level.
fn collect_unknown_keys(
    raw: &serde_json::Value,
    known: &serde_json::Value,
    path: &str,
    at_trigger_root: bool,
    out: &mut Vec<String>,
) {
    let (Some(raw_obj), Some(known_obj)) = (raw.as_object(), known.as_object()) else {
        return;
    };
    for (key, raw_val) in raw_obj {
        let child_path = if path.is_empty() {
            key.clone()
        } else {
            format!("{path}.{key}")
        };
        match known_obj.get(key) {
            None => out.push(child_path),
            Some(known_val) => {
                // The inline pipeline document is opaque here — its keys are a
                // full pipeline config, validated by the pipeline loader.
                if at_trigger_root && key == "config" {
                    continue;
                }
                collect_unknown_keys(raw_val, known_val, &child_path, false, out);
            }
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_lookback_secs() -> u64 {
    86_400
}

fn default_poll_secs() -> u64 {
    30
}
fn default_within_secs() -> u64 {
    86_400
}
fn default_quiet_secs() -> u64 {
    60
}
fn default_min_records() -> u64 {
    1
}
fn default_max_chain_depth() -> u32 {
    8
}
fn default_dataset_poll_secs() -> u64 {
    15
}
fn default_threshold() -> u64 {
    1
}
/// The `Content-Type`s a webhook trigger accepts by default: JSON, including
/// the structured `+json` types (`application/cloudevents+json`, …).
pub fn default_webhook_content_types() -> Vec<String> {
    vec![
        "application/json".to_string(),
        "application/*+json".to_string(),
    ]
}

fn default_webhook_methods() -> Vec<String> {
    vec!["POST".to_string()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_object_arrival_with_defaults() {
        let yaml = r#"
version: 1
triggers:
  - name: drop
    type: object_arrival
    config: ./pipelines/load.yaml
    store: { type: s3, bucket: b, prefix: incoming/ }
"#;
        let f: TriggersFile = crate::yaml::from_str(yaml).unwrap();
        assert_eq!(f.version, 1);
        assert_eq!(f.triggers.len(), 1);
        let t = &f.triggers[0];
        assert_eq!(t.name, "drop");
        assert!(t.enabled);
        assert!(matches!(t.config, Some(PipelineRef::Path(ref p)) if p == "./pipelines/load.yaml"));
        match &t.kind {
            TriggerKind::ObjectArrival {
                poll_interval_secs,
                mode,
                start_at,
                ..
            } => {
                assert_eq!(*poll_interval_secs, 30);
                assert!(matches!(mode, ArrivalMode::PerObject));
                assert!(matches!(start_at, StartAt::Now));
            }
            _ => panic!("wrong kind"),
        }
    }

    #[test]
    fn parses_inline_pipeline_and_webhook_and_queue() {
        let yaml = r#"
version: 1
triggers:
  - name: hook
    type: webhook
    config: { pipeline: { sources: {}, sinks: {} } }
    dedupe_header: Idempotency-Key
    debounce_secs: 30
  - name: drain
    type: queue_depth
    config: ./drain.yaml
    queue: { type: redis, url: "redis://x", key: jobs, kind: stream }
    threshold: 5
"#;
        let f: TriggersFile = crate::yaml::from_str(yaml).unwrap();
        assert!(matches!(f.triggers[0].config, Some(PipelineRef::Inline(_))));
        match &f.triggers[0].kind {
            TriggerKind::Webhook {
                methods,
                dedupe_header,
                debounce_secs,
                content_types,
            } => {
                assert_eq!(content_types, &default_webhook_content_types());
                assert_eq!(methods, &vec!["POST".to_string()]);
                assert_eq!(dedupe_header.as_deref(), Some("Idempotency-Key"));
                assert_eq!(*debounce_secs, 30);
            }
            _ => panic!("wrong kind"),
        }
        match &f.triggers[1].kind {
            TriggerKind::QueueDepth {
                threshold, queue, ..
            } => {
                assert_eq!(*threshold, 5);
                assert!(matches!(
                    queue,
                    QueueSpec::Redis {
                        kind: RedisQueueKind::Stream,
                        ..
                    }
                ));
            }
            _ => panic!("wrong kind"),
        }
    }

    #[test]
    fn rejects_unknown_top_level_field() {
        let yaml = "version: 1\ntriggers: []\nbogus: 1\n";
        assert!(crate::yaml::from_str::<TriggersFile>(yaml).is_err());
    }

    /// Parse the same text both ways: the typed form and a raw JSON `Value`.
    fn parse_both(yaml: &str) -> (TriggersFile, serde_json::Value) {
        let file: TriggersFile = crate::yaml::from_str(yaml).expect("typed parse");
        let raw: serde_json::Value = crate::yaml::from_str(yaml).expect("raw parse");
        (file, raw)
    }

    #[test]
    fn detects_unknown_top_level_trigger_field() {
        // `debounce_sec` is a typo for `debounce_secs` — silently dropped by the
        // flatten-bearing TriggerSpec, so the typed parse alone would accept it.
        let yaml = "\
version: 1
triggers:
  - name: hook
    type: webhook
    config: ./x.yaml
    debounce_sec: 5
";
        let (file, raw) = parse_both(yaml);
        // The bug: the typed parse accepts the typo silently.
        assert_eq!(file.triggers.len(), 1);
        // The fix: the diff surfaces it.
        let unknown = unknown_trigger_fields(&raw, &file);
        assert_eq!(
            unknown,
            vec![("hook".to_string(), "debounce_sec".to_string())]
        );
    }

    #[test]
    fn accepts_all_known_fields_for_every_type() {
        let yaml = "\
version: 1
triggers:
  - name: obj
    type: object_arrival
    enabled: true
    config: ./load.yaml
    run: { name: r, timeout_secs: 10 }
    store: { type: s3, bucket: b, prefix: in/, region: us-east-1, endpoint: http://x }
    poll_interval_secs: 15
    mode: batch
    start_at: beginning
  - name: hook
    type: webhook
    config: { pipeline: { sources: {}, sinks: {} } }
    methods: [POST, PUT]
    dedupe_header: Idempotency-Key
    debounce_secs: 5
  - name: drain
    type: queue_depth
    config: ./drain.yaml
    queue: { type: kafka, brokers: b, topic: t, group: g }
    threshold: 3
    poll_interval_secs: 20
";
        let (file, raw) = parse_both(yaml);
        let unknown = unknown_trigger_fields(&raw, &file);
        assert!(
            unknown.is_empty(),
            "expected no unknown fields, got {unknown:?}"
        );
    }

    #[test]
    fn detects_unknown_nested_store_field() {
        // A typo in an optional nested field (`prefx` for `prefix`) is also
        // silently dropped by the internally-tagged StoreSpec enum.
        let yaml = "\
version: 1
triggers:
  - name: obj
    type: object_arrival
    config: ./load.yaml
    store: { type: s3, bucket: b, prefx: in/ }
";
        let (file, raw) = parse_both(yaml);
        let unknown = unknown_trigger_fields(&raw, &file);
        assert_eq!(
            unknown,
            vec![("obj".to_string(), "store.prefx".to_string())]
        );
    }

    #[test]
    fn ignores_keys_inside_inline_pipeline_config() {
        // The inline `config:` document is a full pipeline config validated
        // elsewhere; its arbitrary keys must not be flagged as unknown.
        let yaml = "\
version: 1
triggers:
  - name: hook
    type: webhook
    config:
      version: 1
      pipeline: { sources: {}, sinks: {} }
      anything_goes_here: true
";
        let (file, raw) = parse_both(yaml);
        let unknown = unknown_trigger_fields(&raw, &file);
        assert!(
            unknown.is_empty(),
            "inline config keys must be ignored, got {unknown:?}"
        );
    }
}
