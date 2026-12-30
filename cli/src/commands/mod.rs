//! Subcommand implementations. Each module owns its `run(...)` entry point
//! and stays free of clap so the integration tests can drive it directly.

pub mod backfill;
#[cfg(feature = "catalog")]
pub mod catalog;
#[cfg(feature = "catalog")]
pub mod cleanup;
pub mod completions;
pub mod conformance;
#[cfg(feature = "contract")]
pub mod contract;
#[cfg(feature = "cli-dev")]
pub mod dev;
pub mod discover;
pub mod dlq;
pub mod doctor;
pub mod explain;
#[cfg(feature = "feeds")]
pub mod feed;
pub mod fmt;
#[cfg(feature = "catalog")]
pub mod history;
pub mod hub;
pub mod init;
pub mod install;
pub mod list;
#[cfg(feature = "otel")]
pub mod logs;
#[cfg(feature = "masking")]
pub mod masking;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod migrate;
pub mod new;
#[cfg(feature = "notify")]
pub mod notify;
pub mod plan;
#[cfg(feature = "policy")]
pub mod policy;
pub mod preview;
pub mod profiling;
pub mod replicate;
pub mod rollback;
pub mod run;
#[cfg(feature = "schedule")]
pub mod schedule;
pub mod schema;
pub mod search;
#[cfg(feature = "serve")]
pub mod serve;
pub mod state;
pub mod status;
#[cfg(feature = "templates")]
pub mod template;
pub mod test;
#[cfg(feature = "catalog")]
pub mod usage;
pub mod validate;
pub mod verify;

use crate::error::CliError;

/// One diagnostic as a line of stderr text: `error: …` / `warning: …` followed
/// by `  caused by: …` lines in text mode; one JSON object (the tracing JSON
/// shape, causes as an array) under `--log-format json` (R203). Every string is
/// redacted. Pure, so both renderings are unit-testable.
pub fn render_diagnostic(
    format: crate::cli::LogFormat,
    level: &str,
    message: &str,
    causes: &[String],
) -> String {
    use crate::secrets::registry::redact;
    if format == crate::cli::LogFormat::Json {
        let mut fields = serde_json::Map::new();
        fields.insert("message".into(), redact(message).into_owned().into());
        if !causes.is_empty() {
            fields.insert(
                "causes".into(),
                causes
                    .iter()
                    .map(|c| serde_json::Value::from(redact(c).into_owned()))
                    .collect(),
            );
        }
        let obj = serde_json::json!({
            "timestamp": chrono::Utc::now().to_rfc3339(),
            "level": level.to_ascii_uppercase(),
            "fields": fields,
            "target": "faucet",
        });
        if let Ok(line) = serde_json::to_string(&obj) {
            return line + "\n";
        }
        // Serialisation cannot fail for these values; fall through to text.
    }
    let prefix = match level.to_ascii_lowercase().as_str() {
        "error" => "error: ",
        "warn" | "warning" => "warning: ",
        _ => "faucet: ",
    };
    let mut out = format!("{prefix}{}\n", redact(message));
    for c in causes {
        out.push_str(&format!("  caused by: {}\n", redact(c)));
    }
    out
}

/// Print one diagnostic to stderr in the process log format.
pub fn emit_diagnostic(level: &str, message: &str, causes: &[String]) {
    eprint!(
        "{}",
        render_diagnostic(crate::cli::log_format(), level, message, causes)
    );
}

/// Print a block of text (a rendered report) to stderr: verbatim in text mode,
/// one JSON diagnostic under `--log-format json`.
pub fn emit_block(level: &str, text: &str) {
    if crate::cli::log_format() == crate::cli::LogFormat::Json {
        emit_diagnostic(level, text.trim_end(), &[]);
    } else {
        eprint!("{text}");
    }
}

/// Render any [`CliError`] on stderr, scrubbing any resolved secret values that
/// may have reached the error chain: a message plus its `caused by` chain in
/// text mode, one JSON object under `--log-format json`.
pub fn report(err: &CliError) {
    let mut causes = Vec::new();
    let mut src = std::error::Error::source(err);
    while let Some(s) = src {
        causes.push(s.to_string());
        src = std::error::Error::source(s);
    }
    emit_diagnostic("error", &err.to_string(), &causes);
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;
    use crate::cli::LogFormat;

    #[test]
    fn text_keeps_the_error_and_caused_by_lines() {
        let out = render_diagnostic(LogFormat::Text, "error", "boom", &["root".into()]);
        assert_eq!(out, "error: boom\n  caused by: root\n");
        assert_eq!(
            render_diagnostic(LogFormat::Text, "warning", "careful", &[]),
            "warning: careful\n"
        );
    }

    #[test]
    fn json_is_one_object_with_the_causes_as_an_array() {
        crate::secrets::registry::register("diagnostic-secret-value");
        let out = render_diagnostic(
            LogFormat::Json,
            "error",
            "boom diagnostic-secret-value",
            &["a".into(), "b".into()],
        );
        assert_eq!(out.lines().count(), 1, "{out}");
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["level"], "ERROR");
        assert_eq!(v["target"], "faucet");
        assert_eq!(v["fields"]["causes"], serde_json::json!(["a", "b"]));
        assert!(!out.contains("diagnostic-secret-value"), "{out}");
        assert!(v["timestamp"].as_str().is_some());
    }

    #[test]
    fn other_levels_use_the_plain_prefix() {
        assert_eq!(
            render_diagnostic(LogFormat::Text, "info", "fyi", &[]),
            "faucet: fyi\n"
        );
    }

    #[test]
    fn reporting_an_error_walks_its_source_chain() {
        // Both go to stderr; this drives the chain walk and the block print.
        report(&CliError::ReadConfig {
            path: "x.yaml".into(),
            source: std::io::Error::other("disk gone"),
        });
        emit_block("warn", "a rendered block\n");
    }
}
