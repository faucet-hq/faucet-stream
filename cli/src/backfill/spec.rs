//! Serde config types for the optional top-level `backfill:` block.
//!
//! The block holds **defaults** for `faucet backfill` (window size,
//! concurrency, timezone); the actual range always comes from the command
//! line (`--from/--to` or `--from-bookmark/--to-bookmark`). Ignored by
//! `faucet run` (like `schedule:` / `replication:`).

use crate::error::{CliError, CliResult};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Top-level `backfill:` defaults block.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct BackfillSpec {
    /// Default window chunk when `--window` is not passed — a duration like
    /// `1d`, `6h`, `30m`, `45s`, or `1w`. Omitted = the whole range runs as a
    /// single unit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
    /// Default max concurrently-running window units when `--concurrency` is
    /// not passed. Defaults to 1 (sequential).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    /// IANA timezone (e.g. `America/New_York`) in which date boundaries like
    /// `--from 2026-06-01` are interpreted and `${now.*}` tokens render.
    /// Defaults to UTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
}

impl BackfillSpec {
    /// Fail-fast validation of the defaults block, run by `faucet validate`
    /// and again by `faucet backfill` before any execution. `source_configs`
    /// are the serialized source configs of the pipeline's root rows — a
    /// `backfill:` block on a pipeline whose source references no
    /// `${backfill.*}` / `${now.*}` scoping token would replay identical data
    /// into every window, so it is rejected here (bookmark-mode backfills
    /// don't need the block at all).
    pub fn validate(&self, source_configs: &[String]) -> CliResult<()> {
        if let Some(w) = &self.window {
            crate::backfill::plan::parse_window(w)?;
        }
        if self.concurrency == Some(0) {
            return Err(CliError::Config(
                "backfill.concurrency must be at least 1".into(),
            ));
        }
        if let Some(tz) = &self.timezone {
            parse_timezone(tz)?;
        }
        // A source scoped only by `${now.*}` tokens that change less often than
        // the default window replays the same data into several windows.
        if let Some(window) = self
            .window
            .as_deref()
            .and_then(|w| crate::backfill::plan::parse_window(w).ok())
            && let Some(note) = source_configs
                .iter()
                .filter(|c| has_scoping_tokens(c))
                .find_map(|c| coarse_scope_note(c, Some(window)))
        {
            return Err(CliError::Config(format!(
                "a source config is scoped only by a `${{now.*}}` token{note} — every window it \
                 shares would replay identical data; use `${{backfill.start}}` / \
                 `${{backfill.end}}`, or a window at least as long as the token changes"
            )));
        }
        if !source_configs.is_empty() && !source_configs.iter().any(|c| has_scoping_tokens(c)) {
            return Err(CliError::Config(
                "the config has a `backfill:` block but no source config references a \
                 `${backfill.start}` / `${backfill.end}` / `${now.*}` token — every window \
                 would replay identical data. Scope the source to the window (e.g. \
                 `query: SELECT * FROM t WHERE updated_at >= '${backfill.start}' AND \
                 updated_at < '${backfill.end}'`), or drop the block and use \
                 `faucet backfill --from-bookmark` instead"
                    .into(),
            ));
        }
        Ok(())
    }
}

/// Whether a serialized source config references a window-scoping token.
pub fn has_scoping_tokens(serialized_config: &str) -> bool {
    crate::interpolate::contains_unescaped(serialized_config, "${backfill.")
        || crate::interpolate::contains_unescaped(serialized_config, "${now.")
}

/// How often a `${now.*}` token's rendering changes, at the coarsest the
/// rendering could be: a month is taken as 31 days and a year as 366, so a
/// window at least that long always lands in a different bucket.
fn now_token_granularity(body: &str) -> chrono::Duration {
    use chrono::Duration;
    match body.strip_prefix("now.").unwrap_or(body) {
        "year" => Duration::days(366),
        "month" => Duration::days(31),
        "date" | "day" => Duration::days(1),
        "hour" => Duration::hours(1),
        "minute" => Duration::minutes(1),
        "second" | "unix" | "datetime" | "iso" => Duration::seconds(1),
        other => match other.strip_prefix("strftime.") {
            Some(format) => strftime_granularity(format),
            // An unknown `${now.*}` is refused elsewhere; a day is the
            // fallback.
            None => Duration::days(1),
        },
    }
}

/// The finest unit a strftime format prints (`%S` is a second, `%H` an hour,
/// `%d` a day, `%m` a month, `%Y` a year); a format that prints none is a day.
fn strftime_granularity(format: &str) -> chrono::Duration {
    use chrono::Duration;
    let mut finest: Option<Duration> = None;
    let mut chars = format.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            continue;
        }
        let Some(spec) = chars.next() else { break };
        let g = match spec {
            'S' | 's' | 'f' | 'T' | 'X' | 'c' | '+' | 'N' => Duration::seconds(1),
            'M' | 'R' => Duration::minutes(1),
            'H' | 'I' | 'k' | 'l' | 'p' | 'P' => Duration::hours(1),
            'd' | 'e' | 'j' | 'a' | 'A' | 'u' | 'w' | 'D' | 'F' | 'x' | 'U' | 'W' | 'V' => {
                Duration::days(1)
            }
            'm' | 'b' | 'B' | 'h' => Duration::days(31),
            'Y' | 'y' | 'C' | 'G' | 'g' => Duration::days(366),
            _ => continue,
        };
        finest = Some(finest.map_or(g, |f| f.min(g)));
    }
    finest.unwrap_or_else(|| Duration::days(1))
}

/// The finest `${now.*}` granularity a serialized config uses, when it names
/// `${now.*}` tokens and no `${backfill.*}` token (which is unique per unit).
fn now_only_granularity(serialized: &str) -> Option<chrono::Duration> {
    if crate::interpolate::contains_unescaped(serialized, "${backfill.") {
        return None;
    }
    let mut finest: Option<chrono::Duration> = None;
    let mut rest = serialized;
    while let Some(at) = rest.find("${now.") {
        let escaped = rest[..at].ends_with('$');
        let body_start = at + 2;
        let Some(len) = rest[body_start..].find('}') else {
            break;
        };
        if !escaped {
            let g = now_token_granularity(&rest[body_start..body_start + len]);
            finest = Some(finest.map_or(g, |f| f.min(g)));
        }
        rest = &rest[body_start + len..];
    }
    finest
}

/// A `${now.*}`-only scope that changes less often than the backfill window:
/// `(token granularity, window)`. Such a scope looks like a per-window token
/// but would give several windows one destination or one replayed source.
/// `None` when the config is not scoped by `${now.*}` alone, when there is one
/// unit (no window), or when the tokens change at least once per window.
pub fn coarse_now_scope(
    serialized: &str,
    window: Option<crate::chunking::WindowStep>,
) -> Option<(chrono::Duration, chrono::Duration)> {
    let window = window?.nominal()?;
    let granularity = now_only_granularity(serialized)?;
    (granularity > window).then_some((granularity, window))
}

/// The sentence a refusal adds when a scope is [`coarse_now_scope`].
pub fn coarse_scope_note(
    serialized: &str,
    window: Option<crate::chunking::WindowStep>,
) -> Option<String> {
    let (granularity, window) = coarse_now_scope(serialized, window)?;
    Some(format!(
        " (its `${{now.*}}` token changes only every {}, the window is {}: several windows would \
         share it)",
        human_duration(granularity),
        human_duration(window)
    ))
}

fn human_duration(d: chrono::Duration) -> String {
    let secs = d.num_seconds();
    if secs % 86_400 == 0 {
        format!("{} day(s)", secs / 86_400)
    } else if secs % 3_600 == 0 {
        format!("{} hour(s)", secs / 3_600)
    } else if secs % 60 == 0 {
        format!("{} minute(s)", secs / 60)
    } else {
        format!("{secs} second(s)")
    }
}

/// Whether `serialized` varies from one backfill unit to the next: it names a
/// `${backfill.*}` token, or `${now.*}` tokens that change at least once per
/// window.
fn varies_per_unit(serialized: &str, window: Option<crate::chunking::WindowStep>) -> bool {
    has_scoping_tokens(serialized) && coarse_now_scope(serialized, window).is_none()
}

/// The file or object destination every unit of a backfill of `node` would
/// write, when it does not vary per unit (no `${backfill.*}` token, and no
/// `${now.*}` token that changes at least once per `window`). Units running at
/// once would clobber each other's scratch files and published objects there
/// (#862 M-096).
pub fn shared_unit_destination(
    node: &crate::expand::ExpandedNode,
    window: Option<crate::chunking::WindowStep>,
) -> Option<String> {
    let dest = crate::registry::sink_shared_destination(&node.sink.kind, &node.sink.config)?;
    (!varies_per_unit(&dest, window)).then_some(dest)
}

/// How a sink would replace its whole destination on every backfill unit —
/// `write_mode: overwrite`, a file sink that truncates its one file, or a
/// remote file writer republishing one fixed object (`if_exists: replace`) —
/// when that destination does not vary per unit (no `${backfill.*}` token, and
/// no `${now.*}` token that changes at least once per `window`). Each unit is
/// its own run, so each would swap away every earlier window's rows.
pub fn replacing_unit_destination(
    node: &crate::expand::ExpandedNode,
    window: Option<crate::chunking::WindowStep>,
) -> Option<String> {
    if varies_per_unit(&node.sink.config.to_string(), window) {
        return None;
    }
    if node
        .sink
        .config
        .get("write_mode")
        .and_then(serde_json::Value::as_str)
        == Some("overwrite")
    {
        return Some("`write_mode: overwrite`".into());
    }
    if let Some(path) = crate::registry::sink_truncating_path(&node.sink.kind, &node.sink.config) {
        return Some(format!("a file it rewrites each run ('{path}')"));
    }
    crate::registry::sink_replaced_object(&node.sink.kind, &node.sink.config)
        .map(|dest| format!("an object it rewrites each run ('{dest}')"))
}

/// The refusal for [`replacing_unit_destination`].
pub fn replacing_destination_error(row: &str, kind: &str, how: &str, units: usize) -> String {
    format!(
        "row '{row}': the {kind} sink replaces its destination on every run ({how}), and each of \
         the {units} backfill units is its own run — every unit would replace the windows before \
         it, leaving only the last. Write with `write_mode: append` or `upsert` (with a `key`), \
         put a per-window token in the destination (e.g. `${{backfill.unit}}`), use --into a \
         sink that appends, or backfill the range as one window (`--window` covering it)"
    )
}

/// The refusal for [`shared_unit_destination`].
pub fn shared_destination_error(row: &str, kind: &str, dest: &str) -> String {
    format!(
        "row '{row}': every backfill unit writes the {kind} sink destination '{dest}', so units \
         running at once would overwrite each other's files — put a per-window token in the \
         path (e.g. `out/${{backfill.unit}}.jsonl`) or run the units one at a time \
         (`--concurrency 1`)"
    )
}

/// Parse an IANA timezone name.
pub fn parse_timezone(name: &str) -> CliResult<faucet_core::time::ChronoZone> {
    name.parse::<faucet_core::time::ChronoZone>().map_err(|_| {
        CliError::Config(format!(
            "'{name}' is not a valid IANA timezone (e.g. UTC, America/New_York)"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunking::WindowStep;
    use chrono::Duration;

    #[test]
    fn now_tokens_are_judged_by_how_often_they_change() {
        let g = |token: &str| now_only_granularity(&format!("out/${{{token}}}.jsonl")).unwrap();
        assert_eq!(g("now.date"), Duration::days(1));
        assert_eq!(g("now.year"), Duration::days(366));
        assert_eq!(g("now.month"), Duration::days(31));
        assert_eq!(g("now.hour"), Duration::hours(1));
        assert_eq!(g("now.minute"), Duration::minutes(1));
        assert_eq!(g("now.unix"), Duration::seconds(1));
        assert_eq!(g("now.iso"), Duration::seconds(1));
        assert_eq!(g("now.strftime.%Y-%m-%d"), Duration::days(1));
        assert_eq!(g("now.strftime.%Y%m%d%H"), Duration::hours(1));
        assert_eq!(g("now.strftime.%Y%m%d%H%M%S"), Duration::seconds(1));
        assert_eq!(g("now.strftime.%Y"), Duration::days(366));
        assert_eq!(
            g("now.strftime.static"),
            Duration::days(1),
            "no specifier: a day"
        );
        // The finest token of several decides; a `${backfill.*}` token makes
        // the destination unique per unit whatever else it holds; an escaped
        // `$${now.` is literal text.
        assert_eq!(
            now_only_granularity("${now.date}/${now.hour}").unwrap(),
            Duration::hours(1)
        );
        assert_eq!(now_only_granularity("${now.date}/${backfill.unit}"), None);
        assert_eq!(now_only_granularity("$${now.date}"), None);
        assert_eq!(now_only_granularity("plain"), None);
    }

    #[test]
    fn a_now_scope_coarser_than_the_window_is_not_a_per_window_scope() {
        let hourly = Some(WindowStep::Absolute(Duration::hours(1)));
        let daily = Some(WindowStep::Days(1));
        let day_scoped = "out/${now.date}.jsonl";
        let (g, w) = coarse_now_scope(day_scoped, hourly).expect("a day token, hourly windows");
        assert_eq!((g, w), (Duration::days(1), Duration::hours(1)));
        assert!(
            coarse_now_scope(day_scoped, daily).is_none(),
            "one unit per day"
        );
        assert!(
            coarse_now_scope(day_scoped, None).is_none(),
            "one unit: nothing collides"
        );
        assert!(coarse_now_scope("out/${now.hour}.jsonl", hourly).is_none());
        assert!(coarse_now_scope("out/${backfill.unit}.jsonl", hourly).is_none());
        assert!(coarse_now_scope("out.jsonl", hourly).is_none());
        let note = coarse_scope_note(day_scoped, hourly).unwrap();
        assert!(
            note.contains("every 1 day(s), the window is 1 hour(s)"),
            "{note}"
        );
        assert!(varies_per_unit("out/${backfill.unit}.jsonl", hourly));
        assert!(varies_per_unit(day_scoped, daily));
        assert!(!varies_per_unit(day_scoped, hourly));
        assert!(!varies_per_unit("out.jsonl", hourly));
        // Sub-minute windows and a minute token.
        assert!(
            coarse_now_scope(
                "${now.minute}",
                Some(WindowStep::Absolute(Duration::seconds(10)))
            )
            .is_some()
        );
        assert_eq!(human_duration(Duration::seconds(90)), "90 second(s)");
        assert_eq!(human_duration(Duration::minutes(5)), "5 minute(s)");
    }

    #[test]
    fn the_defaults_block_refuses_a_source_scoped_only_by_a_coarse_now_token() {
        let spec = BackfillSpec {
            window: Some("1h".into()),
            ..Default::default()
        };
        let err = spec
            .validate(&["{\"url\":\"https://x/${now.date}\"}".to_string()])
            .unwrap_err()
            .to_string();
        assert!(err.contains("changes only every 1 day(s)"), "{err}");
        assert!(
            spec.validate(&["{\"url\":\"https://x/${now.hour}\"}".to_string()])
                .is_ok()
        );
    }

    #[test]
    fn parses_full_block() {
        let yaml = "window: 1d\nconcurrency: 4\ntimezone: America/New_York\n";
        let spec: BackfillSpec = crate::yaml::from_str(yaml).unwrap();
        assert_eq!(spec.window.as_deref(), Some("1d"));
        assert_eq!(spec.concurrency, Some(4));
        spec.validate(&["${backfill.start}".into()]).unwrap();
    }

    #[test]
    fn rejects_unknown_field() {
        assert!(crate::yaml::from_str::<BackfillSpec>("bogus: 1\n").is_err());
    }

    #[test]
    fn rejects_bad_window_concurrency_timezone() {
        let spec = BackfillSpec {
            window: Some("soon".into()),
            ..Default::default()
        };
        assert!(spec.validate(&[]).is_err());
        let spec = BackfillSpec {
            concurrency: Some(0),
            ..Default::default()
        };
        assert!(spec.validate(&[]).is_err());
        let spec = BackfillSpec {
            timezone: Some("Mars/Olympus".into()),
            ..Default::default()
        };
        assert!(spec.validate(&[]).is_err());
    }

    #[test]
    fn rejects_unscoped_source_with_block() {
        let spec = BackfillSpec::default();
        let err = spec
            .validate(&[r#"{"query":"SELECT * FROM t"}"#.into()])
            .unwrap_err();
        assert!(err.to_string().contains("${backfill.start}"), "{err}");
        // A `${now.*}`-scoped source passes.
        spec.validate(&[r#"{"prefix":"dt=${now.date}/"}"#.into()])
            .unwrap();
        // No sources to check (empty) passes.
        spec.validate(&[]).unwrap();
    }

    #[test]
    fn timezone_parses() {
        parse_timezone("UTC").unwrap();
        parse_timezone("America/New_York").unwrap();
        assert!(parse_timezone("Nowhere").is_err());
    }
}
