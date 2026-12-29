//! `run_from_yaml_str` loads a document the way `faucet run` loads a file.
#![cfg(all(feature = "source-file", feature = "sink-file"))]

#[tokio::test]
async fn vars_resolve_and_requires_faucet_is_checked() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().display();
    std::fs::write(dir.path().join("in.jsonl"), "{\"id\":1}\n{\"id\":2}\n").unwrap();
    let yaml = format!(
        "version: 1\nname: vars_load\nvars:\n  base: \"{d}\"\npipeline:\n  source: {{ type: file, config: {{ path: \"${{vars.base}}/in.jsonl\" }} }}\n  sink: {{ type: file, config: {{ path: \"${{vars.base}}/out.jsonl\" }} }}\n"
    );
    let summary = faucet_cli::run_from_yaml_str(&yaml).await.unwrap();
    assert_eq!(summary.failure_count(), 0);
    let out = std::fs::read_to_string(dir.path().join("out.jsonl")).unwrap();
    assert_eq!(out.lines().count(), 2);

    let refused = format!("requires_faucet: \">=999\"\n{yaml}");
    let err = faucet_cli::run_from_yaml_str(&refused).await.unwrap_err();
    assert!(
        matches!(err, faucet_cli::CliError::IncompatibleFaucet { .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn embedded_yaml_run_uses_default_status_selection() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().display();
    std::fs::write(dir.path().join("in.jsonl"), "{\"id\":1}\n").unwrap();
    let yaml = format!(
        r#"
version: 1
pipeline:
  source: {{ type: file, config: {{ path: "{base}/in.jsonl" }} }}
  sources:
    draft: {{ type: file, config: {{ path: "{base}/in.jsonl" }}, status: draft }}
  sink: {{ type: file, config: {{ path: "{base}/active.jsonl" }} }}
matrix:
  - id: active
  - id: parked
    source: {{ ref: draft }}
    sink: {{ config: {{ path: "{base}/parked.jsonl" }} }}
"#
    );
    let summary = faucet_cli::run_from_yaml_str(&yaml).await.unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    assert!(dir.path().join("active.jsonl").exists());
    assert!(!dir.path().join("parked.jsonl").exists());

    let selection = faucet_cli::select::SelectionRequest {
        select: vec!["parked".into()],
        ..Default::default()
    };
    let summary = faucet_cli::run_from_yaml_str_selected(&yaml, Some(&selection))
        .await
        .unwrap();
    assert!(!summary.had_failures(), "{summary:?}");
    assert!(dir.path().join("parked.jsonl").exists());
}

#[tokio::test]
async fn empty_offset_partition_runs_no_source_or_sink() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().display();
    let yaml = format!(
        r#"
version: 1
pipeline:
  source: {{ type: file, config: {{ path: "{base}/missing-${{partition.id}}.jsonl" }} }}
  sink: {{ type: file, config: {{ path: "{base}/out.jsonl" }} }}
partition: {{ kind: offset, total: 0, chunk_size: 10 }}
"#
    );
    let summary = faucet_cli::run_from_yaml_str(&yaml).await.unwrap();
    assert!(summary.invocations.is_empty());

    let path = dir.path().join("pipeline.yaml");
    std::fs::write(&path, &yaml).unwrap();
    let cli = <faucet_cli::cli::Cli as clap::Parser>::try_parse_from([
        "faucet",
        "run",
        path.to_str().unwrap(),
        "--no-env-file",
    ])
    .unwrap();
    faucet_cli::run_command(cli).await.unwrap();
    assert!(!dir.path().join("out.jsonl").exists());
}
