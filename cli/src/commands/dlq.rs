//! `faucet dlq` — inspect / replay / discard dead-letter-queue envelopes.
//!
//! Thin command layer over [`crate::dlq_replay`]: it loads config (for
//! `replay`), calls the orchestration functions, and renders the returned
//! summaries for the terminal (or as JSON with `--json`).

use crate::cli::{DlqArgs, DlqCommand, DlqDiscardArgs, DlqInspectArgs, DlqReplayArgs};
use crate::config::PipelineConfig;
use crate::dlq_replay::{self, ReplayInputs, reader::DlqDecryptor};
use crate::error::{CliError, CliResult};
use chrono::{DateTime, Utc};

/// Serialize a result struct to pretty JSON, mapping the (practically
/// impossible) serialization error to a typed CLI error.
fn to_json<T: serde::Serialize>(value: &T) -> CliResult<String> {
    serde_json::to_string_pretty(value)
        .map_err(|e| CliError::Internal(format!("serializing JSON output: {e}")))
}

/// The DLQ keys from `--encryption-key` / `FAUCET_DLQ_ENCRYPTION_KEY` and
/// `--encryption-key-file`, each registered for log redaction.
fn dlq_keys(keys: &[String], files: &[std::path::PathBuf]) -> CliResult<Vec<String>> {
    let mut out = keys.to_vec();
    for path in files {
        let text = std::fs::read_to_string(path).map_err(|e| {
            CliError::Config(format!(
                "reading --encryption-key-file {}: {e}",
                path.display()
            ))
        })?;
        out.push(text.trim_end().to_string());
    }
    for key in &out {
        crate::secrets::registry::register(key);
    }
    Ok(out)
}

fn decryptor(keys: &[String], files: &[std::path::PathBuf]) -> CliResult<DlqDecryptor> {
    Ok(DlqDecryptor::from_keys(&dlq_keys(keys, files)?)?)
}

/// Dispatch a `faucet dlq` subcommand.
pub async fn run(args: DlqArgs) -> CliResult<()> {
    match args.command {
        DlqCommand::Inspect(a) => inspect(a),
        DlqCommand::Replay(a) => replay(a).await,
        DlqCommand::Discard(a) => discard(a),
    }
}

fn inspect(args: DlqInspectArgs) -> CliResult<()> {
    let dec = decryptor(&args.encryption_key, &args.encryption_key_file)?;
    let summary = dlq_replay::inspect(&args.location, args.reason.as_deref(), args.limit, &dec)?;
    if args.json {
        println!("{}", to_json(&summary)?);
        return Ok(());
    }
    println!("DLQ inspect: {}", summary.location);
    println!(
        "  files read: {}   envelopes: {}   malformed: {}   non-envelope: {}",
        summary.files_read, summary.total_envelopes, summary.malformed, summary.non_envelope
    );
    if summary.undecryptable > 0 {
        println!(
            "  encrypted lines that could not be decrypted: {} (pass --encryption-key)",
            summary.undecryptable
        );
    }
    if let Some(hint) = unsealed_discards_hint(summary.unsealed_discards) {
        println!("  {hint}");
    }
    if !summary.by_reason.is_empty() {
        println!("  by reason:");
        for (reason, count) in &summary.by_reason {
            println!("    {reason:<14} {count}");
        }
    }
    if !summary.by_error_kind.is_empty() {
        println!("  by error kind:");
        for (kind, count) in &summary.by_error_kind {
            println!("    {kind:<20} {count}");
        }
    }
    if !summary.sample.is_empty() {
        println!(
            "  sample ({} of {}):",
            summary.sample.len(),
            summary.total_envelopes
        );
        for env in &summary.sample {
            let reason = env.reason.as_deref().unwrap_or("?");
            let kind = env.error_kind.as_deref().unwrap_or("?");
            let msg = env.error_message.as_deref().unwrap_or("");
            println!("    [{reason}/{kind}] {msg}");
            println!("      {}", env.payload);
        }
    }
    Ok(())
}

async fn replay(args: DlqReplayArgs) -> CliResult<()> {
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;
    let profile = crate::env_loader::effective_profile(args.profile.as_deref());
    let path = match args.config {
        Some(p) => p,
        None => crate::env_loader::discover_config_path(&cwd).ok_or(CliError::NoConfigOrFromEnv)?,
    };

    let cfg = PipelineConfig::from_path_async(&path, profile.as_deref()).await?;
    crate::obs::install(&cfg)?;
    let _otel = crate::obs::flush_on_exit();

    let pipeline_name = cfg.name.clone().unwrap_or_else(|| {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("pipeline")
            .to_owned()
    });
    let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())?;

    let outcome = crate::runtime::local::replay_dlq(
        &crate::runtime::Principal::local(),
        &cfg,
        &args.from,
        ReplayInputs {
            reason: args.reason.as_deref(),
            failed_dlq: args.failed_dlq.as_deref(),
            row: args.row.as_deref(),
            all_rows: args.all_rows,
            dry_run: args.dry_run,
            pipeline_name,
            execution: cfg.execution.clone(),
            auth,
            clock: Utc::now().fixed_offset(),
            decryptor: decryptor(&args.encryption_key, &args.encryption_key_file)?,
            budget: None,
            cancel: None,
        },
    )
    .await?;

    faucet_core::shutdown_otel();

    if args.json {
        println!("{}", to_json(&outcome)?);
        return Ok(());
    }
    if outcome.dry_run {
        println!(
            "DLQ replay (dry-run): {} candidate record(s) from {} would be re-fed; \
             {} would reach the sink. Failures would go to {}.",
            outcome.candidates, args.from, outcome.records_written, outcome.failed_dlq
        );
    } else {
        println!(
            "DLQ replay: {} candidate record(s) from {} re-fed; {} written to the sink. \
             Rows that failed again went to {}.",
            outcome.candidates, args.from, outcome.records_written, outcome.failed_dlq
        );
    }
    if let Some(hint) = unsealed_discards_hint(outcome.unsealed_discards) {
        println!("{hint}");
    }
    if outcome.skipped_unproven > 0 {
        println!(
            "Skipped {} envelope(s) a hash or tokenize masking rule would mask a second time: \
             no verified masking record shows they were masked already (replay them from the \
             row that wrote them).",
            outcome.skipped_unproven
        );
    }
    if outcome.skipped_other_rows > 0 {
        println!(
            "Skipped {} envelope(s) another pipeline or row wrote (pass --all-rows to replay \
             them through this row, or --row to pick theirs).",
            outcome.skipped_other_rows
        );
    }
    Ok(())
}

fn discard(args: DlqDiscardArgs) -> CliResult<()> {
    let before_ms = match args.before.as_deref() {
        Some(s) => Some(parse_before(s, Utc::now())?),
        None => None,
    };
    let dec = decryptor(&args.encryption_key, &args.encryption_key_file)?;
    if args.reseal_plain {
        let recorded = dlq_replay::reseal_plain_discards(&args.location, &dec)?;
        if args.json {
            println!("{}", to_json(&serde_json::json!({ "resealed": recorded }))?);
        } else {
            println!("DLQ discard: re-recorded {recorded} discard entr(ies) sealed with the key.");
        }
        return Ok(());
    }
    let outcome = dlq_replay::discard(
        &args.location,
        args.reason.as_deref(),
        before_ms,
        args.delete || args.purge,
        &dec,
    )?;
    if args.purge {
        let purged = dlq_replay::purge_with(&args.location, &dec)?;
        if args.json {
            println!(
                "{}",
                to_json(&serde_json::json!({ "discard": outcome, "purge": purged }))?
            );
        } else {
            println!(
                "DLQ discard: purged {} envelope(s) from {} file(s).",
                purged.purged, purged.files_rewritten
            );
            if let Some(hint) = unsealed_discards_hint(purged.unsealed_discards) {
                println!("{hint}");
            }
        }
        return Ok(());
    }
    if args.json {
        println!("{}", to_json(&outcome)?);
        return Ok(());
    }
    if args.delete {
        println!(
            "DLQ discard: marked {} envelope(s) discarded across {} file(s) (still on disk; \
             --purge removes them).",
            outcome.discarded, outcome.files_rewritten
        );
    } else {
        println!(
            "DLQ discard: archived {} envelope(s) across {} file(s){}.",
            outcome.discarded,
            outcome.files_rewritten,
            if outcome.archived_to.is_empty() {
                String::new()
            } else {
                format!(" → {}", outcome.archived_to.join(", "))
            }
        );
    }
    Ok(())
}

/// The notice for discard entries a sealed DLQ holds unsealed, if any.
fn unsealed_discards_hint(count: usize) -> Option<String> {
    (count > 0).then(|| {
        format!(
            "{count} discard entr(ies) in sealed DLQ files were written without the key and are \
             not honoured, so those lines are still read; to discard them again, run \
             `faucet dlq discard <location> --reseal-plain` with the key"
        )
    })
}

/// Parse a `--before` value into an epoch-millis cutoff: an RFC3339 timestamp
/// (`2026-06-01T00:00:00Z`), or a relative age (`7d` / `24h` / `30m` / `45s`)
/// subtracted from `now`.
fn parse_before(s: &str, now: DateTime<Utc>) -> CliResult<i64> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    if let Some(cutoff) = parse_relative_age(s, now) {
        return Ok(cutoff);
    }
    Err(CliError::Config(format!(
        "--before '{s}' is not an RFC3339 timestamp or a relative age like 7d / 24h / 30m / 45s"
    )))
}

/// Parse a relative age like `7d` into an epoch-millis cutoff (`now - age`).
/// Returns `None` if `s` is not `<positive-int><d|h|m|s>`.
fn parse_relative_age(s: &str, now: DateTime<Utc>) -> Option<i64> {
    let last = s.chars().last()?;
    let (num, unit) = s.split_at(s.len() - last.len_utf8());
    let n: i64 = num.parse().ok()?;
    if n <= 0 {
        return None;
    }
    let secs = match unit {
        "d" => n.checked_mul(86_400)?,
        "h" => n.checked_mul(3_600)?,
        "m" => n.checked_mul(60)?,
        "s" => n,
        _ => return None,
    };
    now.checked_sub_signed(chrono::Duration::try_seconds(secs)?)
        .map(|t| t.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsealed_discard_entries_get_a_notice() {
        assert_eq!(unsealed_discards_hint(0), None);
        let hint = unsealed_discards_hint(3).unwrap();
        assert!(
            hint.starts_with("3 discard") && hint.contains("--reseal-plain"),
            "{hint}"
        );
    }

    #[test]
    fn out_of_range_or_multibyte_ages_are_rejected_not_panicking() {
        assert_eq!(parse_relative_age("99999999999999999s", now()), None);
        assert_eq!(parse_relative_age("9999999999999d", now()), None);
        assert_eq!(parse_relative_age("7é", now()), None);
        assert!(parse_before("99999999999999999s", now()).is_err());
    }

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-07-06T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn parse_before_rfc3339() {
        let ms = parse_before("2026-06-01T00:00:00Z", now()).unwrap();
        assert_eq!(
            ms,
            DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .timestamp_millis()
        );
    }

    #[test]
    fn parse_before_relative_ages() {
        let now = now();
        assert_eq!(
            parse_before("1d", now).unwrap(),
            (now - chrono::Duration::seconds(86_400)).timestamp_millis()
        );
        assert_eq!(
            parse_before("2h", now).unwrap(),
            (now - chrono::Duration::seconds(7_200)).timestamp_millis()
        );
        assert_eq!(
            parse_before("30m", now).unwrap(),
            (now - chrono::Duration::seconds(1_800)).timestamp_millis()
        );
    }

    #[test]
    fn parse_before_rejects_garbage() {
        assert!(parse_before("soon", now()).is_err());
        assert!(parse_before("0d", now()).is_err());
        assert!(parse_before("-5d", now()).is_err());
        assert!(parse_before("7y", now()).is_err());
    }
}
