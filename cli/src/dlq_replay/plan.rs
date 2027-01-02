//! Pure planning for `faucet dlq` — validate a reason filter, derive the
//! fresh "replay-failed" DLQ location, build the replay [`ExpandedNode`], and
//! decide per-line discard actions. Kept free of IO so it is exhaustively
//! unit-testable; the IO shims live in [`mod`](super) and [`reader`](super::reader).

use crate::config::{ConnectorSpec, DlqSpec, OnBatchErrorSpec, PipelineConfig};
use crate::dlq_replay::reader::{DlqDecryptor, DlqReaderSource, ReplayTarget, SourceOverride};
use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole, expand};
use faucet_core::{DlqReason, UnwrappedEnvelope};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// Validate a user-supplied `--reason` filter against the closed set of DLQ
/// reason values (`partial` / `dlq_all` / `quality` / `schema_drift` /
/// `contract`). Returns the owned string on success.
pub fn validate_reason(reason: Option<&str>) -> CliResult<Option<String>> {
    match reason {
        None => Ok(None),
        Some(r) => {
            if DlqReason::from_serde_str(r).is_some() {
                Ok(Some(r.to_owned()))
            } else {
                let allowed = DlqReason::ALL
                    .iter()
                    .map(|r| r.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(CliError::Config(format!(
                    "unknown --reason '{r}'; expected one of: {allowed}"
                )))
            }
        }
    }
}

/// Whether `path` is a replay-failure DLQ [`default_failed_dlq_path`] names
/// (`x.replay-failed.jsonl` or `replay-failed.jsonl`).
pub fn is_replay_failure(path: &std::path::Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "replay-failed.jsonl" || n.ends_with(".replay-failed.jsonl"))
}

/// Derive the default "replay-failed" DLQ path for a set of source files:
/// a `replay-failed.jsonl` sibling next to the first file (or, when the
/// source is a single file `x.jsonl`, `x.replay-failed.jsonl`). Guaranteed
/// distinct from any single-file source so replay can never re-feed itself.
pub fn default_failed_dlq_path(from_files: &[PathBuf]) -> PathBuf {
    match from_files {
        [only] => {
            let stem = only.file_stem().and_then(|s| s.to_str()).unwrap_or("dlq");
            let parent = only.parent().unwrap_or_else(|| Path::new("."));
            parent.join(format!("{stem}.replay-failed.jsonl"))
        }
        _ => {
            let parent = from_files
                .first()
                .and_then(|p| p.parent())
                .unwrap_or_else(|| Path::new("."));
            parent.join("replay-failed.jsonl")
        }
    }
}

/// The sink kind a replay's fresh failure DLQ is written with: the `file`
/// sink when compiled in, else the deprecated `jsonl` sink.
pub const FAILED_DLQ_KIND: &str = if cfg!(feature = "sink-file") {
    "file"
} else {
    "jsonl"
};

/// Build a fresh JSON Lines DLQ spec pointing at `path`, inheriting the batching
/// policy and the `encryption` block of the original node's DLQ (if any) so
/// replay behaves like the original run — only the destination changes.
pub fn failed_dlq_spec(path: &Path, original: Option<&DlqSpec>) -> DlqSpec {
    let encryption = original.and_then(|o| o.sink.config.get("encryption").cloned());
    failed_dlq_spec_sealed(path, original, encryption)
}

/// [`failed_dlq_spec`] sealing the fresh DLQ with `encryption` (an
/// `encryption:` block), so re-failed rows are never written in clear.
pub fn failed_dlq_spec_sealed(
    path: &Path,
    original: Option<&DlqSpec>,
    encryption: Option<Value>,
) -> DlqSpec {
    let mut config = json!({ "path": path.to_string_lossy() });
    if let Some(enc) = encryption {
        config["encryption"] = enc;
    }
    let sink = ConnectorSpec {
        kind: FAILED_DLQ_KIND.to_string(),
        config,
        transforms: None,
        inherit_transforms: true,
        status: None,
        tags: Vec::new(),
        complete_for: None,
        attributes: Default::default(),
    };
    match original {
        Some(o) => DlqSpec {
            sink,
            on_batch_error: o.on_batch_error,
            max_failures_per_page: o.max_failures_per_page,
            max_failures_total: o.max_failures_total,
            include_original_payload: o.include_original_payload,
            allow_duplicates_on_dlq_all: o.allow_duplicates_on_dlq_all,
        },
        None => DlqSpec {
            sink,
            on_batch_error: OnBatchErrorSpec::default(),
            max_failures_per_page: None,
            max_failures_total: None,
            include_original_payload: true,
            allow_duplicates_on_dlq_all: false,
        },
    }
}

/// Select the node to replay from an expanded config: the one whose id equals
/// `row` if given, otherwise the first root. Child nodes cannot be replayed on
/// their own (they need parent records to resolve `${parent.path}`), so only
/// roots are eligible.
pub fn select_replay_node(nodes: Vec<ExpandedNode>, row: Option<&str>) -> CliResult<ExpandedNode> {
    let roots = || nodes.iter().filter(|n| matches!(n.role, NodeRole::Root));
    let chosen = match row {
        Some(id) => nodes.iter().position(|n| n.id == id).ok_or_else(|| {
            CliError::Config(format!(
                "row '{id}' not found in config (roots: {})",
                roots()
                    .map(|n| n.id.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })?,
        None => nodes
            .iter()
            .position(|n| matches!(n.role, NodeRole::Root))
            .ok_or_else(|| CliError::Config("config has no root pipeline to replay".into()))?,
    };
    let node = &nodes[chosen];
    if !matches!(node.role, NodeRole::Root) {
        return Err(CliError::Config(format!(
            "row '{}' is a child node; only root pipelines can be replayed directly",
            node.id
        )));
    }
    Ok(nodes.into_iter().nth(chosen).expect("index in range"))
}

/// Build the replay node from the referenced config: expand it, pick the
/// target root, swap its source for a [`DlqReaderSource`] over `from_files`,
/// force at-least-once delivery, drop the state block (a replay is a fresh
/// whole-location read), and point failures at a *fresh* DLQ so a replayed
/// row that fails again can never re-feed the source location.
///
/// A replay only ever *adds* the dead-lettered records: the sink's
/// `write_mode: overwrite` and a file sink's replace mode become appends
/// ([`replay_sink_config`]), and scoped cleanup is dropped — a handful of
/// replayed rows is never the complete set a cleanup deletes against. Unless
/// `all_rows` is set, only envelopes the target pipeline and row wrote are
/// replayed ([`replay_target`]).
/// How a replay into `node` treats payloads its row is not shown to have
/// masked already ([`super::reader::ForeignMasking`]); `None` without a
/// `masking:` block.
pub fn foreign_masking(
    cfg: &PipelineConfig,
    node: &ExpandedNode,
) -> CliResult<Option<super::reader::ForeignMasking>> {
    #[cfg(feature = "masking")]
    if let Some(spec) = &node.masking {
        let ids = [node.sink_ref.as_str(), node.sink.kind.as_str()];
        return Ok(Some(
            super::reader::ForeignMasking::new(
                super::reader::ReplayTarget {
                    pipeline: cfg.name.clone(),
                    row: node.id.clone(),
                },
                Some(std::sync::Arc::new(
                    faucet_core::CompiledMasking::compile_for_sink(spec, &ids)
                        .map_err(|e| CliError::Config(format!("masking: {e}")))?,
                )),
            )
            .with_proof(
                super::proof::checked_for()
                    .map(|tenant| super::proof::ProofCheck::new(spec.clone(), &ids, tenant)),
            ),
        ));
    }
    #[cfg(not(feature = "masking"))]
    let _ = (cfg, node);
    Ok(None)
}

pub fn build_replay_node(
    cfg: &PipelineConfig,
    from_files: Vec<PathBuf>,
    reason: Option<String>,
    failed_dlq: &Path,
    row: Option<&str>,
    decryptor: DlqDecryptor,
    all_rows: bool,
) -> CliResult<ExpandedNode> {
    let selected = select_replay_node(expand(cfg)?, row)?;
    build_replay_for_node(
        cfg, from_files, reason, failed_dlq, &selected, decryptor, all_rows,
    )
}

pub(super) fn build_replay_for_node(
    cfg: &PipelineConfig,
    from_files: Vec<PathBuf>,
    reason: Option<String>,
    failed_dlq: &Path,
    selected: &ExpandedNode,
    decryptor: DlqDecryptor,
    all_rows: bool,
) -> CliResult<ExpandedNode> {
    // Loop guard: the fresh DLQ must not be one of the source files.
    if from_files.iter().any(|f| same_file(f, failed_dlq)) {
        return Err(CliError::Config(format!(
            "replay-failed DLQ '{}' is one of the source files — replayed failures would re-feed \
             the source; pass a different --failed-dlq",
            failed_dlq.display()
        )));
    }

    let mut node = crate::sub_run::derive(
        selected,
        crate::sub_run::SubRun::DlqReplay,
        selected.id.clone(),
    );
    // The replayed row's own DLQ policy and key, not the first root's.
    let original_dlq = node.dlq.clone();

    let sealing = decryptor.sealing_value().or_else(|| {
        original_dlq
            .as_ref()
            .and_then(|o| o.sink.config.get("encryption").cloned())
    });
    let target = replay_target(cfg, &node, all_rows);
    let foreign = foreign_masking(cfg, &node)?;
    let reader = DlqReaderSource::new(from_files, reason, decryptor)
        .with_target(target)
        .with_foreign_masking(foreign);
    node.source_override = Some(SourceOverride::new(Box::new(reader)));

    // A DLQ envelope's `payload` is the record as it entered the *write* path —
    // i.e. already transformed and already masked (the masking pass runs first per
    // page, so quarantine and write-failure envelopes both hold masked values).
    // Re-running those two passes on replay would apply them a second time, and
    // neither is idempotent: the `hash` transform and masking's `hash`/`tokenize`
    // actions would produce H(H(x)), breaking the joinability masking exists to
    // guarantee. Payloads another row wrote (an all-rows replay, or an envelope
    // naming no writer) are masked by the reader instead; `set` would re-stamp `${now.*}` with the replay time; `cast` /
    // `json_parse` / `split` would re-run against already-converted values. So a
    // replay skips both (#456 H3).
    //
    // The quality and contract passes are deliberately kept: they are pure
    // predicates over the record, so re-checking is idempotent — and a replay is
    // exactly when you want them re-enforced.
    // Masking is opted out by name rather than cleared, so the policy
    // backstop still knows which columns are masked (#875).
    node.transforms.clear();
    node.opt_outs.push(faucet_core::OptOut {
        pass: faucet_core::Pass::Masking,
        reason: "DLQ payloads were masked before they were dead-lettered, and masking is not \
                 idempotent"
            .into(),
    });

    node.sink.config = replay_sink_config(&node.sink)?;
    node.dlq = Some(failed_dlq_spec_sealed(
        failed_dlq,
        original_dlq.as_ref(),
        sealing,
    ));
    Ok(node)
}

/// The pipeline and row whose envelopes a replay through `node` keeps;
/// `None` (every envelope) when `all_rows` is set.
pub fn replay_target(
    cfg: &PipelineConfig,
    node: &ExpandedNode,
    all_rows: bool,
) -> Option<ReplayTarget> {
    (!all_rows).then(|| ReplayTarget {
        pipeline: cfg.name.clone(),
        row: node.id.clone(),
    })
}

/// The target sink config a replay writes with. A replay adds the
/// dead-lettered records to what the destination holds, so nothing in it may
/// replace the destination: `write_mode: overwrite` (which would swap in a
/// table holding only the replayed rows) becomes `append`, and a file sink
/// that replaces its file each run appends instead (a remote sink without a
/// fixed `path` writes new objects and is left as is). A sink that can only
/// write one whole file (a local `.parquet` file) is refused.
pub fn replay_sink_config(sink: &ConnectorSpec) -> CliResult<Value> {
    let mut cfg = sink.config.clone();
    let Value::Object(map) = &mut cfg else {
        return Ok(cfg);
    };
    if map.get("write_mode").and_then(Value::as_str) == Some("overwrite") {
        tracing::warn!(
            sink = %sink.kind,
            "dlq replay: the target sink has `write_mode: overwrite`; the replayed records are \
             appended to the destination instead of replacing it"
        );
        map.insert("write_mode".into(), Value::String("append".into()));
    }
    match sink.kind.as_str() {
        "jsonl" | "csv" => {
            map.insert("append".into(), Value::Bool(true));
        }
        kind if IF_EXISTS_DLQ_KINDS.contains(&kind) && names_fixed_file(kind, &sink.config) => {
            let set = map.remove("if_exists").or_else(|| map.remove("mode"));
            let keep = set
                .as_ref()
                .and_then(Value::as_str)
                .is_some_and(|m| matches!(m, "error" | "error_if_exists"));
            map.insert(
                "if_exists".into(),
                if keep {
                    set.unwrap_or(Value::Null)
                } else {
                    Value::String("append".into())
                },
            );
        }
        "parquet" => {
            if let Some(path) = crate::registry::sink_truncating_path("parquet", &sink.config) {
                return Err(CliError::Config(format!(
                    "dlq replay: the target `parquet` sink writes one whole file ('{path}'), which \
                     a replay would replace with only the replayed records; replay through a row \
                     whose sink appends (`--row`), or point the sink at a directory or a \
                     `{{part}}` path"
                )));
            }
        }
        _ => {}
    }
    Ok(cfg)
}

/// The raw `encryption` value of a config's local JSON Lines DLQ sink (a
/// `jsonl` sink, or a `file` sink writing JSON Lines), if any — the key that
/// sealed the DLQ file a replay reads back.
pub fn dlq_encryption_value(dlq: Option<&DlqSpec>) -> Option<&serde_json::Value> {
    let dlq = dlq?;
    if !writes_json_lines(&dlq.sink)
        || (dlq.sink.kind == "file" && file_sink_compresses(&dlq.sink.config))
    {
        return None;
    }
    dlq.sink.config.get("encryption")
}

/// Whether a DLQ sink writes local JSON Lines files the DLQ tooling reads
/// back line by line: a `jsonl` sink, or a `file` sink whose `format` (or,
/// under `auto`, whose path's extension) is JSON Lines — compressed only when
/// the path names the codec (`.gz` / `.zst`), since the reader decodes by name.
pub fn writes_json_lines(sink: &ConnectorSpec) -> bool {
    let readable = match sink.kind.as_str() {
        "jsonl" => true,
        "file" => file_sink_format(&sink.config) == Some(faucet_core::FileFormat::JsonLines),
        _ => false,
    };
    readable && file_sink_compresses(&sink.config) == path_names_codec(&sink.config)
}

fn path_names_codec(config: &serde_json::Value) -> bool {
    config
        .get("path")
        .and_then(|p| p.as_str())
        .is_some_and(|p| {
            let p = p.to_ascii_lowercase();
            p.ends_with(".gz") || p.ends_with(".zst")
        })
}

fn file_sink_format(config: &serde_json::Value) -> Option<faucet_core::FileFormat> {
    match config.get("format").and_then(|f| f.as_str()) {
        None | Some("auto") => config
            .get("path")
            .and_then(|p| p.as_str())
            .and_then(faucet_core::FileFormat::from_path),
        Some("json_lines") => Some(faucet_core::FileFormat::JsonLines),
        Some(_) => None,
    }
}

/// Whether a `file` / `jsonl` sink config compresses its output: an explicit
/// `gzip`/`zstd`, or `auto` (the default) with a `.gz`/`.zst` path.
fn file_sink_compresses(config: &serde_json::Value) -> bool {
    match config.get("compression").and_then(|c| c.as_str()) {
        Some("gzip" | "zstd") => true,
        None | Some("auto") => config
            .get("path")
            .and_then(|p| p.as_str())
            .map(|p| {
                let p = p.to_ascii_lowercase();
                p.ends_with(".gz") || p.ends_with(".zst")
            })
            .unwrap_or(false),
        Some(_) => false,
    }
}

/// Refuse a `file` DLQ sink that is both compressed and encrypted: the file
/// sink seals such a file whole, so neither `faucet dlq` nor `faucet status`
/// could read it back envelope by envelope.
pub fn check_dlq_sink(sink: &ConnectorSpec, context: &str) -> CliResult<()> {
    dlq_append_config(sink, context)?;
    if sink.kind == "file"
        && sink.config.get("encryption").is_some_and(|e| !e.is_null())
        && file_sink_compresses(&sink.config)
    {
        return Err(CliError::Config(format!(
            "{context}: a `file` DLQ sink cannot combine `compression` with `encryption` — \
             the whole file is sealed, so `faucet dlq` and `faucet status` cannot read it \
             line by line; drop the compression (a sealed JSON Lines DLQ stays per-line)"
        )));
    }
    Ok(())
}

/// File-writing sinks whose existing-file behaviour is the `if_exists` field.
const IF_EXISTS_DLQ_KINDS: &[&str] = &["file", "s3", "gcs", "azure-blob", "sftp"];

/// Whether an `if_exists` sink writes a fixed file name, so `if_exists`
/// decides what happens to an existing file. A remote sink without `path`
/// (sftp: `file_name`) names every file uniquely per run and never replaces
/// one; the file writer refuses `if_exists` other than `replace` there.
fn names_fixed_file(kind: &str, config: &Value) -> bool {
    kind == "file" || crate::registry::sink_shared_destination(kind, config).is_some()
}

/// The DLQ sink config with appending forced on (#789 CLI-03) — for a remote
/// sink only when it names a fixed object (`path` / `file_name`); without one
/// every run writes new objects and nothing is replaced. A dead-letter
/// file holds the only copy of rows whose bookmark has already moved on, so a
/// DLQ must never replace it. An explicit replace setting, or a single-file
/// format that cannot be appended to, is refused instead of silently changed.
pub fn dlq_append_config(sink: &ConnectorSpec, context: &str) -> CliResult<Value> {
    let mut cfg = sink.config.clone();
    let refuse = |what: &str| {
        Err(CliError::Config(format!(
            "{context}: a `{}` DLQ sink {what} — it would replace the dead letters of earlier \
             runs, whose only copy it holds. Leave the setting unset (a DLQ always appends)",
            sink.kind
        )))
    };
    let Value::Object(map) = &mut cfg else {
        return Ok(cfg);
    };
    match sink.kind.as_str() {
        "jsonl" | "csv" => {
            if map.get("append").and_then(Value::as_bool) == Some(false) {
                return refuse("sets `append: false`");
            }
            map.insert("append".into(), Value::Bool(true));
        }
        kind if IF_EXISTS_DLQ_KINDS.contains(&kind) && names_fixed_file(kind, &sink.config) => {
            let set = map.remove("if_exists").or_else(|| map.remove("mode"));
            match set.as_ref().and_then(Value::as_str) {
                None | Some("append") => {
                    map.insert("if_exists".into(), Value::String("append".into()));
                }
                Some("error" | "error_if_exists") => {
                    map.insert("if_exists".into(), set.unwrap_or(Value::Null));
                }
                Some(other) => return refuse(&format!("sets `if_exists: {other}`")),
            }
        }
        "parquet" if crate::registry::sink_truncating_path("parquet", &sink.config).is_some() => {
            return refuse("writes one fixed `.parquet` file, which cannot be appended to");
        }
        _ => {}
    }
    Ok(cfg)
}

/// Two paths refer to the same file. Uses canonicalization when both exist,
/// falling back to a lexical compare (the fresh DLQ usually does not exist yet).
fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(ca), Ok(cb)) => ca == cb,
        // One of them does not exist yet: compare the normalised spellings
        // (`./x`, `x//y`, `x/../y`, absolute and relative forms of one path).
        _ => {
            let key = |p: &Path| {
                crate::registry::sink_destination_key(
                    "file",
                    &serde_json::json!({ "path": p.to_string_lossy() }),
                )
            };
            match (key(a), key(b)) {
                (Some(ka), Some(kb)) => ka == kb,
                _ => a == b,
            }
        }
    }
}

/// Whether a discard filter selects a given envelope: its reason must match
/// (when a filter is set) and, when `before_ms` is set, its `ts_ms` must be
/// strictly older. An envelope missing `ts_ms` is never discarded by an
/// age filter (we cannot prove it is old).
pub fn envelope_selected(
    env: &UnwrappedEnvelope,
    reason: Option<&str>,
    before_ms: Option<i64>,
) -> bool {
    let reason_ok = match reason {
        None => true,
        Some(want) => env.reason.as_deref() == Some(want),
    };
    let age_ok = match before_ms {
        None => true,
        Some(cutoff) => env.ts_ms.is_some_and(|ts| ts < cutoff),
    };
    reason_ok && age_ok
}

/// Decide whether a raw discard-candidate line should be kept or discarded.
/// Only DLQ envelopes matching the filter are discarded; blank, malformed,
/// and non-envelope lines are always kept (we never mangle non-faucet content).
pub fn discard_keep_line(
    line: &str,
    dec: &DlqDecryptor,
    reason: Option<&str>,
    before_ms: Option<i64>,
) -> bool {
    use crate::dlq_replay::reader::{LineOutcome, classify_line_with};
    match classify_line_with(line, dec) {
        LineOutcome::Envelope(env) => !envelope_selected(&env, reason, before_ms),
        // Blank / malformed / non-envelope / undecryptable lines are always
        // preserved verbatim — we never mangle content we cannot prove is a
        // matching envelope.
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dlq_spec(kind: &str, config: Value) -> ConnectorSpec {
        ConnectorSpec {
            kind: kind.into(),
            config,
            transforms: None,
            inherit_transforms: true,
            status: None,
            tags: Vec::new(),
            complete_for: None,
            attributes: Default::default(),
        }
    }

    #[test]
    fn dlq_append_config_forces_append_or_refuses() {
        let ok = |kind: &str, cfg: Value| dlq_append_config(&dlq_spec(kind, cfg), "dlq").unwrap();
        let err = |kind: &str, cfg: Value| {
            dlq_append_config(&dlq_spec(kind, cfg), "row 'r' dlq")
                .unwrap_err()
                .to_string()
        };

        assert_eq!(ok("jsonl", json!({"path": "d.jsonl"}))["append"], true);
        assert_eq!(
            ok("csv", json!({"path": "d.csv", "append": true}))["append"],
            true
        );
        assert!(err("jsonl", json!({"path": "d", "append": false})).contains("append: false"));

        let file = ok("file", json!({"path": "d.jsonl", "mode": "append"}));
        assert_eq!(file["if_exists"], "append");
        assert!(file.get("mode").is_none());
        assert_eq!(
            ok("s3", json!({"bucket": "b", "path": "dlq.jsonl"}))["if_exists"],
            "append"
        );
        // Without a fixed name every run writes new objects: left as is.
        assert_eq!(ok("s3", json!({"bucket": "b"})), json!({"bucket": "b"}));
        assert_eq!(
            ok("gcs", json!({"bucket": "b", "if_exists": "replace"})),
            json!({"bucket": "b", "if_exists": "replace"})
        );
        assert_eq!(
            ok("sftp", json!({"path": "p", "if_exists": "error"}))["if_exists"],
            "error"
        );
        let e = err(
            "gcs",
            json!({"bucket": "b", "path": "d.jsonl", "if_exists": "replace"}),
        );
        assert!(
            e.contains("row 'r' dlq") && e.contains("if_exists: replace"),
            "{e}"
        );

        let fixed = json!({"destination": {"type": "local_path", "path": "d.parquet"}});
        assert!(err("parquet", fixed).contains(".parquet"));
        let rolling = json!({"destination": {"type": "local_path", "path": "d.parquet"},
                             "max_rows_per_file": 10});
        assert_eq!(ok("parquet", rolling.clone()), rolling);

        assert_eq!(ok("stdout", json!({})), json!({}));
        assert_eq!(ok("jsonl", json!("not-an-object")), json!("not-an-object"));
    }

    fn env(reason: Option<&str>, ts_ms: Option<i64>) -> UnwrappedEnvelope {
        UnwrappedEnvelope {
            payload: json!({}),
            reason: reason.map(str::to_owned),
            error_kind: None,
            error_message: None,
            record_index: None,
            pipeline: None,
            row: None,
            sink: None,
            ts_ms,
            masking: None,
        }
    }

    #[test]
    fn validate_reason_accepts_known_and_rejects_unknown() {
        assert_eq!(validate_reason(None).unwrap(), None);
        assert_eq!(
            validate_reason(Some("quality")).unwrap().as_deref(),
            Some("quality")
        );
        assert_eq!(
            validate_reason(Some("schema_drift")).unwrap().as_deref(),
            Some("schema_drift")
        );
        let err = validate_reason(Some("sink_error")).unwrap_err();
        assert!(format!("{err}").contains("unknown --reason"));
    }

    #[test]
    fn default_failed_dlq_path_single_file() {
        let p = default_failed_dlq_path(&[PathBuf::from("/data/dlq.jsonl")]);
        assert_eq!(p, PathBuf::from("/data/dlq.replay-failed.jsonl"));
    }

    #[test]
    fn default_failed_dlq_path_multi_file() {
        let p = default_failed_dlq_path(&[
            PathBuf::from("/data/a.jsonl"),
            PathBuf::from("/data/b.jsonl"),
        ]);
        assert_eq!(p, PathBuf::from("/data/replay-failed.jsonl"));
    }

    #[test]
    fn failed_dlq_is_written_with_the_file_sink() {
        let spec = failed_dlq_spec(Path::new("failed.jsonl"), None);
        #[cfg(feature = "sink-file")]
        assert_eq!(spec.sink.kind, "file");
        assert!(writes_json_lines(&spec.sink));
    }

    fn dlq_sink(kind: &str, config: serde_json::Value) -> DlqSpec {
        DlqSpec {
            sink: ConnectorSpec {
                kind: kind.into(),
                config,
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            on_batch_error: OnBatchErrorSpec::Propagate,
            max_failures_per_page: None,
            max_failures_total: None,
            include_original_payload: false,
            allow_duplicates_on_dlq_all: false,
        }
    }

    #[test]
    fn encryption_key_is_picked_up_from_a_json_lines_file_dlq() {
        let key = json!({"key": "k"});
        for config in [
            json!({"path": "dlq.jsonl", "encryption": key}),
            json!({"path": "dlq.ndjson", "format": "auto", "encryption": key}),
            json!({"path": "dlq/", "format": "json_lines", "encryption": key}),
        ] {
            let d = dlq_sink("file", config);
            assert_eq!(dlq_encryption_value(Some(&d)), Some(&key));
        }
        let d = dlq_sink("jsonl", json!({"path": "dlq.jsonl", "encryption": key}));
        assert_eq!(dlq_encryption_value(Some(&d)), Some(&key));
        for (kind, config) in [
            ("file", json!({"path": "dlq.csv", "encryption": key})),
            (
                "file",
                json!({"path": "dlq.jsonl", "format": "csv", "encryption": key}),
            ),
            ("file", json!({"path": "dlq.jsonl.gz", "encryption": key})),
            ("s3", json!({"path": "dlq.jsonl", "encryption": key})),
        ] {
            assert_eq!(dlq_encryption_value(Some(&dlq_sink(kind, config))), None);
        }
        assert_eq!(dlq_encryption_value(None), None);
    }

    #[test]
    fn compressed_dlqs_are_read_back_only_when_the_name_says_so() {
        for (kind, config, readable) in [
            ("jsonl", json!({"path": "dlq.jsonl.gz"}), true),
            ("file", json!({"path": "dlq.jsonl.zst"}), true),
            (
                "jsonl",
                json!({"path": "dlq.jsonl", "compression": "gzip"}),
                false,
            ),
            (
                "file",
                json!({"path": "dlq.jsonl.gz", "compression": "none"}),
                false,
            ),
            ("jsonl", json!({"path": "dlq.jsonl"}), true),
        ] {
            assert_eq!(
                writes_json_lines(&dlq_sink(kind, config.clone()).sink),
                readable,
                "{kind} {config}"
            );
        }
    }

    #[test]
    fn a_compressed_encrypted_file_dlq_is_refused() {
        let key = json!({"key": "k"});
        for config in [
            json!({"path": "dlq.jsonl.gz", "encryption": key}),
            json!({"path": "dlq.jsonl.zst", "compression": "auto", "encryption": key}),
            json!({"path": "dlq.jsonl", "compression": "gzip", "encryption": key}),
            json!({"path": "dlq.jsonl", "compression": "zstd", "encryption": key}),
        ] {
            let err = check_dlq_sink(&dlq_sink("file", config).sink, "row `r` dlq").unwrap_err();
            assert!(
                matches!(&err, CliError::Config(m) if m.contains("row `r` dlq") && m.contains("compression")),
                "{err}"
            );
        }
        for (kind, config) in [
            ("file", json!({"path": "dlq.jsonl", "encryption": key})),
            ("file", json!({"path": "dlq.jsonl.gz"})),
            (
                "file",
                json!({"path": "dlq.jsonl.gz", "compression": "none", "encryption": key}),
            ),
            ("file", json!({"path": "dlq.jsonl.gz", "encryption": null})),
            ("jsonl", json!({"path": "dlq.jsonl.gz", "encryption": key})),
        ] {
            check_dlq_sink(&dlq_sink(kind, config).sink, "ctx").unwrap();
        }
    }

    #[test]
    fn failed_dlq_spec_inherits_budgets() {
        let orig = DlqSpec {
            sink: ConnectorSpec {
                kind: "jsonl".into(),
                config: json!({"path": "orig.jsonl"}),
                transforms: None,
                inherit_transforms: true,
                status: None,
                tags: Vec::new(),
                complete_for: None,
                attributes: Default::default(),
            },
            on_batch_error: OnBatchErrorSpec::DlqAll,
            max_failures_per_page: Some(5),
            max_failures_total: Some(50),
            include_original_payload: true,
            allow_duplicates_on_dlq_all: false,
        };
        let spec = failed_dlq_spec(Path::new("failed.jsonl"), Some(&orig));
        assert_eq!(spec.sink.kind, FAILED_DLQ_KIND);
        assert_eq!(spec.sink.config["path"], "failed.jsonl");
        assert_eq!(spec.on_batch_error, OnBatchErrorSpec::DlqAll);
        assert_eq!(spec.max_failures_per_page, Some(5));
    }

    #[test]
    fn failed_dlq_spec_keeps_the_original_encryption() {
        let mut orig = failed_dlq_spec(Path::new("orig.jsonl"), None);
        orig.sink.config["encryption"] = json!({"key": "k"});
        let spec = failed_dlq_spec(Path::new("failed.jsonl"), Some(&orig));
        assert_eq!(spec.sink.config["encryption"], json!({"key": "k"}));
        let plain = failed_dlq_spec(Path::new("f.jsonl"), None);
        assert!(plain.sink.config.get("encryption").is_none());
    }

    #[test]
    fn failed_dlq_spec_defaults_without_original() {
        let spec = failed_dlq_spec(Path::new("f.jsonl"), None);
        assert_eq!(spec.on_batch_error, OnBatchErrorSpec::default());
        assert_eq!(spec.max_failures_per_page, None);
        assert!(spec.include_original_payload);
    }

    #[test]
    fn envelope_selected_reason_and_age() {
        let e = env(Some("quality"), Some(1000));
        assert!(envelope_selected(&e, None, None));
        assert!(envelope_selected(&e, Some("quality"), None));
        assert!(!envelope_selected(&e, Some("contract"), None));
        assert!(envelope_selected(&e, Some("quality"), Some(2000))); // older than cutoff
        assert!(!envelope_selected(&e, Some("quality"), Some(500))); // newer than cutoff
        // No ts_ms → never selected by an age filter.
        let no_ts = env(Some("quality"), None);
        assert!(!envelope_selected(&no_ts, None, Some(2000)));
    }

    #[test]
    fn discard_keep_line_only_touches_matching_envelopes() {
        let matching = json!({
            "payload": {"id": 1}, "reason": "quality", "ts_ms": 100,
            "error": {"kind": "QualityFailure", "message": "x"}
        })
        .to_string();
        // Matching envelope with reason filter → discarded (not kept).
        assert!(!discard_keep_line(
            &matching,
            &DlqDecryptor::default(),
            Some("quality"),
            None
        ));
        // Non-matching reason → kept.
        assert!(discard_keep_line(
            &matching,
            &DlqDecryptor::default(),
            Some("contract"),
            None
        ));
        // Non-envelope / blank / malformed → always kept.
        assert!(discard_keep_line(
            r#"{"a":1}"#,
            &DlqDecryptor::default(),
            None,
            None
        ));
        assert!(discard_keep_line("", &DlqDecryptor::default(), None, None));
        assert!(discard_keep_line(
            "not json",
            &DlqDecryptor::default(),
            Some("quality"),
            None
        ));
    }
}

#[cfg(test)]
mod replay_shaping_tests {
    use super::*;
    use crate::config::PipelineConfig;
    use faucet_core::DeliveryMode;

    /// Build the replay node for `cfg` with fixed paths.
    fn replay_node(cfg: &PipelineConfig) -> ExpandedNode {
        build_replay_node(
            cfg,
            vec![PathBuf::from("./dlq.jsonl")],
            None,
            Path::new("./failed.jsonl"),
            None,
            DlqDecryptor::default(),
            false,
        )
        .expect("builds")
    }

    fn cfg(extra: &str) -> PipelineConfig {
        let yaml = format!(
            r#"version: 1
name: replay-shape
pipeline:
{extra}  source: {{ type: csv, config: {{ path: ./in.csv }} }}
  sink: {{ type: jsonl, config: {{ path: ./out.jsonl }} }}
  dlq:
    sink: {{ type: jsonl, config: {{ path: ./dlq.jsonl }} }}
"#
        );
        PipelineConfig::from_text(&yaml, Path::new("test.yaml")).expect("parses")
    }

    /// #456 H3: a DLQ payload is already transformed, so a replay must not run the
    /// chain again — `hash`, `set ${now.*}`, `cast`, and `json_parse` are not
    /// idempotent, and re-applying them writes values the original path would
    /// never have produced.
    #[test]
    fn replay_drops_the_transform_chain() {
        let cfg = cfg("  transforms:\n    - { type: keys_case, config: { mode: snake } }\n");
        // Sanity: the config really does declare a chain, so the assertion below is
        // about the replay shaping and not about an empty config.
        let expanded = crate::expand::expand(&cfg).unwrap();
        assert_eq!(expanded[0].transforms.len(), 1);

        let node = replay_node(&cfg);
        assert!(
            node.transforms.is_empty(),
            "the chain already ran before the payload was captured"
        );
        assert!(node.source_override.is_some());
        assert_eq!(node.delivery, DeliveryMode::AtLeastOnce);
        assert!(node.state.is_none());
    }

    /// …and the payload is already masked, so the masking pass is dropped too:
    /// masking's `hash`/`tokenize` would produce H(H(x)), breaking the
    /// joinability masking exists to guarantee. It is opted out by name (#875),
    /// so the policy backstop still knows which columns are masked.
    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn replay_drops_masking() {
        let cfg = cfg(
            "  masking:\n    rules:\n      - name: h\n        match: { fields: [email] }\n        action: { type: hash }\n",
        );
        assert!(crate::expand::expand(&cfg).unwrap()[0].masking.is_some());
        let node = replay_node(&cfg);
        assert!(
            node.opt_outs
                .iter()
                .any(|o| o.pass == faucet_core::Pass::Masking),
            "the payload in the envelope is already masked"
        );
        let opts = crate::executor::ExecuteOptions::for_tests("replay");
        let built = crate::governance::governance_for(crate::governance::GovernanceRequest {
            node: &node,
            opts: &opts,
            pipeline: "p",
            row: &node.id,
            run_id: "r",
            cancel: &tokio_util::sync::CancellationToken::new(),
            meter: None,
        })
        .await
        .unwrap();
        assert!(!built.governance.is_active(faucet_core::Pass::Masking));
        assert!(
            built
                .governance
                .opted_out(faucet_core::Pass::Masking)
                .is_some_and(|r| r.contains("already masked") || r.contains("masked before"))
        );
    }

    /// An all-rows replay masks the payloads another row (or an unnamed
    /// writer) dead-lettered with the target sink's rules, and leaves the
    /// target row's own payloads as they were written.
    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn an_all_rows_replay_masks_payloads_other_rows_wrote() {
        let cfg = cfg(
            "  masking:\n    rules:\n      - name: h\n        match: { fields: [email] }\n        action: { type: redact, mask: \"***\" }\n",
        );
        let dir = tempfile::tempdir().unwrap();
        let dlq = dir.path().join("in.jsonl");
        let row = crate::expand::expand(&cfg).unwrap()[0].id.clone();
        let env = |pipeline: &str, row: &str, email: &str| {
            serde_json::json!({
                "error": {"kind": "Sink", "message": "boom"}, "reason": "partial",
                "payload": {"email": email}, "ts_ms": 1,
                "pipeline": pipeline, "row": row, "record_index": 0,
            })
            .to_string()
        };
        std::fs::write(
            &dlq,
            [
                env("replay-shape", &row, "own@x.example"),
                env("other", "r2", "a@x.example"),
                env("", "", "b@x.example"),
            ]
            .join("\n"),
        )
        .unwrap();
        let node = build_replay_node(
            &cfg,
            vec![dlq],
            None,
            &dir.path().join("failed.jsonl"),
            None,
            DlqDecryptor::default(),
            true,
        )
        .unwrap();
        let source = node.source_override.as_ref().unwrap().take().unwrap();
        let mut emails: Vec<String> = source
            .fetch_all()
            .await
            .unwrap()
            .iter()
            .map(|r| r["email"].as_str().unwrap().to_string())
            .collect();
        emails.sort();
        assert_eq!(emails, vec!["***", "***", "own@x.example"]);
    }

    /// The replayed row's own `dlq:` (policy and seal) carries over, not the
    /// first root's (#789 CLI-96).
    #[test]
    fn replay_keeps_the_selected_rows_dlq_policy() {
        let cfg = PipelineConfig::from_text(
            r#"version: 1
name: p
pipeline:
  source: { type: csv, config: { path: ./in.csv } }
  sink: { type: jsonl, config: { path: ./out.jsonl } }
  dlq: { sink: { type: jsonl, config: { path: ./a-dlq.jsonl } } }
matrix:
  - id: a
    sink: { config: { path: ./a.jsonl } }
  - id: b
    sink: { config: { path: ./b.jsonl } }
    dlq:
      sink: { type: jsonl, config: { path: ./b-dlq.jsonl, encryption: { key: "${env:B_DLQ_KEY}" } } }
      max_failures_total: 7
"#,
            Path::new("p.yaml"),
        )
        .unwrap();
        let node = build_replay_node(
            &cfg,
            vec![PathBuf::from("./b-dlq.jsonl")],
            None,
            Path::new("./failed.jsonl"),
            Some("b"),
            DlqDecryptor::default(),
            false,
        )
        .expect("builds");
        let dlq = node.dlq.expect("a fresh DLQ");
        assert_eq!(dlq.max_failures_total, Some(7));
        assert!(dlq.sink.config.get("encryption").is_some());
    }

    /// Quality is a pure check, so a replay keeps enforcing it.
    #[cfg(feature = "quality")]
    #[test]
    fn replay_keeps_quality() {
        let cfg = cfg(
            "  quality:\n    record:\n      - { type: not_null, field: id, on_failure: abort }\n",
        );
        let node = build_replay_node(
            &cfg,
            vec![PathBuf::from("./dlq.jsonl")],
            None,
            Path::new("./failed.jsonl"),
            None,
            DlqDecryptor::default(),
            false,
        )
        .expect("builds");
        assert!(node.quality.is_some(), "checks are idempotent; keep them");
    }

    fn spec(kind: &str, config: Value) -> ConnectorSpec {
        ConnectorSpec {
            kind: kind.into(),
            config,
            transforms: None,
            inherit_transforms: true,
            status: None,
            tags: Vec::new(),
            complete_for: None,
            attributes: Default::default(),
        }
    }

    /// A replay never replaces the destination: overwrite becomes append and
    /// a replacing file sink appends.
    #[test]
    fn replay_sink_config_never_replaces() {
        let c = replay_sink_config(&spec(
            "sqlite",
            json!({"table_name": "t", "write_mode": "overwrite"}),
        ))
        .unwrap();
        assert_eq!(c["write_mode"], "append");
        let c = replay_sink_config(&spec(
            "sqlite",
            json!({"write_mode": "upsert", "key": ["id"]}),
        ))
        .unwrap();
        assert_eq!(c["write_mode"], "upsert");
        let c = replay_sink_config(&spec("jsonl", json!({"path": "o.jsonl"}))).unwrap();
        assert_eq!(c["append"], true);
        let c = replay_sink_config(&spec(
            "file",
            json!({"path": "o.jsonl", "mode": "overwrite", "write_mode": "overwrite"}),
        ))
        .unwrap();
        assert_eq!(c["if_exists"], "append");
        assert_eq!(c["write_mode"], "append");
        assert!(c.get("mode").is_none());
        let c = replay_sink_config(&spec(
            "s3",
            json!({"bucket": "b", "path": "o.jsonl", "if_exists": "error_if_exists"}),
        ))
        .unwrap();
        assert_eq!(c["if_exists"], "error_if_exists");
        let c = replay_sink_config(&spec("s3", json!({"bucket": "b", "path": "o.jsonl"}))).unwrap();
        assert_eq!(c["if_exists"], "append");
        // A remote sink naming objects per run is left as is.
        for kind in ["s3", "gcs", "azure-blob", "sftp"] {
            let cfg = json!({"bucket": "b", "container": "c", "host": "h", "prefix": "p/"});
            assert_eq!(
                replay_sink_config(&spec(kind, cfg.clone())).unwrap(),
                cfg,
                "{kind}"
            );
        }
        let err = replay_sink_config(&spec(
            "parquet",
            json!({"destination": {"type": "local_path", "path": "o.parquet"}}),
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("o.parquet"), "{err}");
        let c = replay_sink_config(&spec(
            "parquet",
            json!({"destination": {"type": "local_path", "path": "dir/"}}),
        ))
        .unwrap();
        assert_eq!(c["destination"]["path"], "dir/");
        assert_eq!(
            replay_sink_config(&spec("stdout", Value::Null)).unwrap(),
            Value::Null
        );
    }

    /// A replay to a remote sink that names objects per run still builds.
    #[cfg(feature = "sink-s3")]
    #[tokio::test]
    async fn replay_to_a_path_less_object_store_sink_builds() {
        for cfg in [
            json!({"bucket": "b", "prefix": "exports/", "region": "us-east-1"}),
            json!({"bucket": "b", "path": "o.jsonl", "region": "us-east-1"}),
        ] {
            let c = replay_sink_config(&spec("s3", cfg)).unwrap();
            let auth = crate::auth_catalog::AuthCatalog::default();
            crate::registry::build_sink("s3", c.clone(), &auth)
                .await
                .unwrap_or_else(|e| panic!("{c}: {e}"));
        }
    }

    /// The replay node of an overwrite row with scoped cleanup appends and
    /// runs no cleanup.
    #[test]
    fn replay_node_drops_overwrite_and_cleanup() {
        let cfg = PipelineConfig::from_text(
            r#"version: 1
name: p
pipeline:
  source:
    type: csv
    config: { path: ./in.csv }
    complete_for: { scope: { acct: 7 }, on_missing: delete }
  sink: { type: sqlite, config: { database_url: "sqlite::memory:", table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id] } }
"#,
            Path::new("p.yaml"),
        )
        .unwrap();
        assert!(
            crate::expand::expand(&cfg).unwrap()[0]
                .cleanup_scope
                .is_some()
        );
        let node = replay_node(&cfg);
        assert!(node.cleanup_scope.is_none());

        let cfg = PipelineConfig::from_text(
            r#"version: 1
name: p
pipeline:
  source: { type: csv, config: { path: ./in.csv } }
  sink: { type: sqlite, config: { database_url: "sqlite::memory:", table_name: t, column_mapping: auto_map, write_mode: overwrite } }
"#,
            Path::new("p.yaml"),
        )
        .unwrap();
        assert_eq!(replay_node(&cfg).sink.config["write_mode"], "append");
    }

    #[test]
    fn replay_target_names_the_row_unless_all_rows() {
        let cfg = cfg("");
        let node = crate::expand::expand(&cfg).unwrap().remove(0);
        let t = replay_target(&cfg, &node, false).unwrap();
        assert_eq!(t.pipeline.as_deref(), Some("replay-shape"));
        assert_eq!(t.row, node.id);
        assert!(replay_target(&cfg, &node, true).is_none());
    }
}
