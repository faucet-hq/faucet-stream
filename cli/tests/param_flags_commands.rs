//! G-CLI-CMD-L5: every command that loads a config accepts `--param` /
//! `--param-env`, so a config declaring a required param is usable with
//! `rollback`, `verify`, `backfill`, `mirror`, `discover`, `profiling`,
//! `status`, `state` and `notify test`, not only `run` / `plan` / `doctor`.
#![cfg(all(feature = "source-csv", feature = "sink-jsonl"))]

use clap::Parser;
use faucet_cli::cli::Cli;
use faucet_cli::error::CliError;
use std::path::Path;

async fn run(args: &[&str]) -> Result<(), CliError> {
    let mut argv = vec!["faucet"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("argv parses");
    Box::pin(faucet_cli::run_command(cli)).await
}

fn config(dir: &Path) -> String {
    std::fs::write(dir.join("in.csv"), "id\n1\n").unwrap();
    let text = format!(
        r#"version: 1
name: p
params:
  src: {{ type: string, required: true }}
pipeline:
  source: {{ type: csv, config: {{ path: "${{param.src}}" }} }}
  sink: {{ type: jsonl, config: {{ path: {out} }} }}
"#,
        out = dir.join("out.jsonl").display()
    );
    let p = dir.join("p.yaml");
    std::fs::write(&p, text).unwrap();
    p.display().to_string()
}

fn missing_param(e: &CliError) -> bool {
    let t = e.to_string();
    t.contains("src") && (t.contains("required") || t.contains("param"))
}

#[tokio::test]
async fn commands_bind_a_required_param_from_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let src = format!("src={}", dir.path().join("in.csv").display());
    let cases: Vec<Vec<&str>> = vec![
        vec!["rollback", "--list", "--no-env-file", &cfg],
        vec!["verify", "--no-env-file", &cfg],
        vec![
            "backfill",
            "--from",
            "2026-01-01",
            "--to",
            "2026-01-02",
            "--no-env-file",
            &cfg,
        ],
        vec!["mirror", "--no-env-file", &cfg],
        vec!["discover", "--no-env-file", &cfg],
        vec!["profiling", "show", "--no-env-file", &cfg],
        vec!["status", "--no-env-file", &cfg],
        vec!["notify", "test", "--no-env-file", &cfg],
    ];
    for case in cases {
        let without = run(&case).await.expect_err(&format!("{case:?} fails"));
        assert!(
            missing_param(&without),
            "{case:?} without the flag must fail on the missing param, got: {without}"
        );
        let mut with = case.clone();
        with.extend(["--param", &src]);
        if let Err(e) = run(&with).await {
            assert!(
                !missing_param(&e),
                "{case:?} with --param must get past binding, got: {e}"
            );
        }
    }
}
