//! `faucet conformance` — score connectors against the faucet SDK contract and
//! report a maturity tier + capabilities (#330).

use crate::cli::ConformanceArgs;
use crate::conformance::{Report, Tier, build_reports};
use crate::error::{CliError, CliResult};

/// Execute the `conformance` command.
pub async fn run(args: ConformanceArgs) -> CliResult<()> {
    // `--matrix` prints the generated capability matrix and exits — the scoring
    // flags do not apply.
    if args.export {
        return export(args.require_all);
    }
    if args.matrix {
        print!("{}", crate::conformance::capability_matrix_markdown());
        return Ok(());
    }
    let kind_filter = match args.kind.as_deref() {
        None => None,
        Some("source") => Some("source"),
        Some("sink") => Some("sink"),
        Some(other) => {
            return Err(CliError::Config(format!(
                "--kind must be 'source' or 'sink' (got '{other}')"
            )));
        }
    };

    if args.schema {
        let checked = schema_findings(args.name.as_deref(), kind_filter)?;
        let (report, failing) = render_schema_report(&checked, args.json)?;
        println!("{report}");
        return match failing {
            0 => Ok(()),
            findings => Err(CliError::SchemaQualityFailed { findings }),
        };
    }

    // Parse the optional `--min-tier` gate up front so a typo fails fast.
    let min_tier = match args.min_tier.as_deref() {
        None => None,
        Some(s) => Some(Tier::parse(s).ok_or_else(|| {
            CliError::Config(format!(
                "--min-tier must be one of stable/experimental/beta/draft (got '{s}')"
            ))
        })?),
    };

    let mut reports: Vec<Report> = build_reports()
        .into_iter()
        .filter(|r| kind_filter.is_none_or(|k| r.kind == k))
        .filter(|r| args.name.as_deref().is_none_or(|n| r.name == n))
        .collect();
    reports.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.name.cmp(&b.name)));

    if reports.is_empty() {
        if let Some(name) = &args.name {
            return Err(CliError::Config(format!(
                "no connector named '{name}' is compiled into this binary (try `faucet list`)"
            )));
        }
        return Err(CliError::Config(
            "no connectors matched the filter".to_string(),
        ));
    }

    if args.json {
        let json = serde_json::to_string_pretty(&reports)
            .map_err(|e| CliError::Config(format!("serialize conformance report: {e}")))?;
        println!("{json}");
    } else if args.name.is_some() {
        // A single named connector → detailed scorecard.
        for r in &reports {
            println!(
                "{} {} ({}) — {} · {}/100",
                r.tier.badge(),
                r.name,
                r.kind,
                r.tier.label(),
                r.score
            );
            for d in &r.dimensions {
                println!(
                    "  {} {:<24} (+{:>2})  {}",
                    if d.met { "✓" } else { "·" },
                    d.name,
                    d.points,
                    d.note
                );
            }
            if !r.badges.is_empty() {
                println!("  capabilities: {}", r.badges.join(", "));
            }
            println!("  badge: {}", r.tier.badge_url());
        }
    } else {
        // All connectors → one line each, highest score first.
        println!(
            "faucet connector conformance  ({} connectors)\n",
            reports.len()
        );
        for r in &reports {
            let caps = if r.badges.is_empty() {
                String::new()
            } else {
                format!("  · {}", r.badges.join(", "))
            };
            println!(
                "{} {:<15} {:<7} {:>3}/100  {}{}",
                r.tier.badge(),
                r.name,
                r.kind,
                r.score,
                r.tier.label(),
                caps
            );
        }
        let stable = reports
            .iter()
            .filter(|r| matches!(r.tier, Tier::Stable))
            .count();
        println!("\n{}/{} connectors at Stable.", stable, reports.len());
    }

    // `--min-tier` gate: fail if any scored connector is below the bar.
    if let Some(min) = min_tier {
        let below: Vec<&Report> = reports
            .iter()
            .filter(|r| r.tier.rank() < min.rank())
            .collect();
        if !below.is_empty() {
            let names: Vec<String> = below
                .iter()
                .map(|r| format!("{} {} ({})", r.name, r.kind, r.tier.label()))
                .collect();
            return Err(CliError::Config(format!(
                "{} connector(s) below the required `{}` tier: {}",
                below.len(),
                min.label(),
                names.join(", ")
            )));
        }
    }

    Ok(())
}

/// One connector's result under `faucet conformance --schema`.
#[derive(Debug, serde::Serialize)]
struct SchemaChecked {
    kind: &'static str,
    name: String,
    findings: Vec<SchemaFinding>,
}

#[derive(Debug, serde::Serialize)]
struct SchemaFinding {
    pointer: String,
    check: &'static str,
    review: bool,
    message: String,
}

/// Run the schema quality checker over every compiled-in connector the
/// filters select.
fn schema_findings(name: Option<&str>, only: Option<&str>) -> CliResult<Vec<SchemaChecked>> {
    use faucet_core::schema_quality::{Options, check};
    let sources = crate::registry::source_kinds()
        .into_iter()
        .map(|k| ("source", k));
    let sinks = crate::registry::sink_kinds()
        .into_iter()
        .map(|k| ("sink", k));
    let mut out = Vec::new();
    for (kind, connector) in sources.chain(sinks) {
        if only.is_some_and(|k| k != kind) || name.is_some_and(|n| n != connector) {
            continue;
        }
        let schema = match kind {
            "source" => crate::registry::source_schema(connector)?,
            _ => crate::registry::sink_schema(connector)?,
        };
        let findings = check(&format!("{kind}:{connector}"), &schema, &Options::default())
            .into_iter()
            .map(|f| SchemaFinding {
                pointer: f.pointer,
                check: f.check.as_str(),
                review: f.check.is_review(),
                message: f.message,
            })
            .collect();
        out.push(SchemaChecked {
            kind,
            name: connector.to_string(),
            findings,
        });
    }
    match (out.is_empty(), name) {
        (true, Some(name)) => Err(CliError::Config(format!(
            "no connector named '{name}' is compiled into this binary (try `faucet list`)"
        ))),
        (true, None) => Err(CliError::Config(
            "no connectors matched the filter".to_string(),
        )),
        (false, _) => Ok(out),
    }
}

/// The `--schema` report and the number of findings that are not review items.
fn render_schema_report(checked: &[SchemaChecked], json: bool) -> CliResult<(String, usize)> {
    let all = || checked.iter().flat_map(|c| &c.findings);
    let failing = all().filter(|f| !f.review).count();
    let review = all().filter(|f| f.review).count();
    if json {
        let text = serde_json::to_string_pretty(checked)
            .map_err(|e| CliError::Config(format!("serialize schema report: {e}")))?;
        return Ok((text, failing));
    }
    let mut out = format!(
        "faucet config schema quality  ({} connectors)\n",
        checked.len()
    );
    for c in checked.iter().filter(|c| !c.findings.is_empty()) {
        out.push_str(&format!("\n{} {}\n", c.kind, c.name));
        for f in &c.findings {
            let mark = if f.review { " (review)" } else { "" };
            out.push_str(&format!(
                "  {}: {}{mark}: {}\n",
                if f.pointer.is_empty() {
                    "/"
                } else {
                    &f.pointer
                },
                f.check,
                f.message
            ));
        }
    }
    out.push_str(&format!(
        "\n{failing} finding(s), {review} review item(s) across {} connector(s).",
        checked.len()
    ));
    Ok((out, failing))
}

/// `faucet conformance --export`: print the Connector Hub export.
fn export(require_all: bool) -> CliResult<()> {
    let doc =
        crate::connector_export::build_export(&crate::registry_index::RegistryIndex::embedded());
    let missing = crate::connector_export::missing(&doc);
    if require_all && !missing.is_empty() {
        return Err(CliError::Config(format!(
            "{} registry connector(s) are not compiled into this binary: {}",
            missing.len(),
            missing.join(", ")
        )));
    }
    let json = serde_json::to_string_pretty(&doc)
        .map_err(|e| CliError::Config(format!("serialize connector export: {e}")))?;
    println!("{json}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(name: Option<&str>, kind: Option<&str>, json: bool) -> ConformanceArgs {
        ConformanceArgs {
            name: name.map(str::to_string),
            kind: kind.map(str::to_string),
            all: false,
            json,
            min_tier: None,
            matrix: false,
            export: false,
            require_all: false,
            schema: false,
        }
    }

    #[tokio::test]
    async fn schema_flag_checks_every_connector_and_exits_with_the_finding_count() {
        for json in [false, true] {
            let mut a = args(None, None, json);
            a.schema = true;
            match run(a).await {
                Ok(()) => {}
                Err(CliError::SchemaQualityFailed { findings }) => assert!(findings > 0),
                Err(other) => panic!("{other:?}"),
            }
        }
        let all = schema_findings(None, None).unwrap();
        let sinks = schema_findings(None, Some("sink")).unwrap();
        assert!(!sinks.is_empty() && sinks.len() < all.len());
        assert!(sinks.iter().all(|c| c.kind == "sink"));
        let one = schema_findings(Some("postgres"), Some("source")).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!((one[0].kind, one[0].name.as_str()), ("source", "postgres"));
    }

    #[tokio::test]
    async fn schema_flag_refuses_an_unknown_connector_or_an_empty_filter() {
        let mut a = args(Some("definitely-not-a-connector"), None, false);
        a.schema = true;
        let err = run(a).await.unwrap_err().to_string();
        assert!(err.contains("no connector named"), "{err}");
        let mut a = args(None, Some("neither"), false);
        a.schema = true;
        assert!(run(a).await.is_err());
    }

    #[test]
    fn schema_report_counts_rules_apart_from_review_items() {
        let finding = |pointer: &str, check: &'static str, review| SchemaFinding {
            pointer: pointer.to_string(),
            check,
            review,
            message: "why".to_string(),
        };
        let checked = vec![
            SchemaChecked {
                kind: "source",
                name: "a".to_string(),
                findings: vec![
                    finding("/properties/body", "untyped", false),
                    finding("", "union", false),
                    finding("/properties/codec", "enum", true),
                ],
            },
            SchemaChecked {
                kind: "sink",
                name: "clean".to_string(),
                findings: Vec::new(),
            },
        ];
        let (text, failing) = render_schema_report(&checked, false).unwrap();
        assert_eq!(failing, 2);
        assert!(text.starts_with("faucet config schema quality  (2 connectors)\n\nsource a\n"));
        assert!(
            text.contains("  /properties/body: untyped: why\n"),
            "{text}"
        );
        assert!(text.contains("  /: union: why\n"), "{text}");
        assert!(
            text.contains("  /properties/codec: enum (review): why\n"),
            "{text}"
        );
        assert!(!text.contains("sink clean"), "{text}");
        assert!(text.ends_with("2 finding(s), 1 review item(s) across 2 connector(s)."));
        let (json, failing) = render_schema_report(&checked, true).unwrap();
        assert_eq!(failing, 2);
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed[0]["findings"][2]["review"], true);
        assert_eq!(parsed[1]["name"], "clean");
        let (_, none) = render_schema_report(&checked[1..], false).unwrap();
        assert_eq!(none, 0);
    }

    #[test]
    fn schema_flag_excludes_the_scoring_modes() {
        use clap::Parser;
        for other in ["--matrix", "--export", "--min-tier=stable"] {
            let argv = ["faucet", "conformance", "--schema", other];
            assert!(crate::cli::Cli::try_parse_from(argv).is_err(), "{other}");
        }
        assert!(
            crate::cli::Cli::try_parse_from([
                "faucet",
                "conformance",
                "--schema",
                "rest",
                "--json"
            ])
            .is_ok()
        );
    }

    #[tokio::test]
    async fn matrix_flag_prints_and_exits_ok() {
        let mut a = args(None, None, false);
        a.matrix = true;
        assert!(run(a).await.is_ok());
    }

    #[tokio::test]
    async fn export_flag_prints_and_exits_ok() {
        let mut a = args(None, None, false);
        a.export = true;
        assert!(run(a).await.is_ok());
    }

    #[test]
    fn generated_matrix_has_expected_cells() {
        let m = crate::conformance::capability_matrix_markdown();
        assert!(m.contains("# Connector capability matrix"));
        // A capable sink row and an append-only sink's absence from the sink rows.
        assert!(
            m.contains("| `postgres` | ✓ | ✓ | ✓ |"),
            "postgres row: {m}"
        );
        assert!(
            m.contains("| `iceberg` | ✓ |  | ✓ |"),
            "iceberg is append-only: {m}"
        );
        // jsonl is not a capable sink, so it never appears as a matrix row.
        assert!(!m.contains("| `jsonl` |"), "jsonl has no capability: {m}");
    }

    #[tokio::test]
    async fn runs_over_all_connectors() {
        assert!(run(args(None, None, false)).await.is_ok());
    }

    #[tokio::test]
    async fn runs_json_with_source_filter() {
        assert!(run(args(None, Some("source"), true)).await.is_ok());
    }

    #[tokio::test]
    async fn single_connector_detailed_view() {
        // postgres is compiled into the default test build.
        assert!(run(args(Some("postgres"), None, false)).await.is_ok());
    }

    #[tokio::test]
    async fn unknown_connector_is_an_error() {
        assert!(
            run(args(Some("definitely-not-a-connector"), None, false))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn bad_kind_is_an_error() {
        assert!(run(args(None, Some("neither"), false)).await.is_err());
    }

    #[tokio::test]
    async fn min_tier_stable_passes_for_builtins() {
        // Every built-in scores Stable, so the strictest gate must pass.
        let mut a = args(None, None, false);
        a.min_tier = Some("stable".into());
        assert!(run(a).await.is_ok());
    }

    #[tokio::test]
    async fn bad_min_tier_is_an_error() {
        let mut a = args(None, None, true);
        a.min_tier = Some("platinum".into());
        assert!(run(a).await.is_err());
    }
}
