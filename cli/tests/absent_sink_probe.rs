//! GAP1-L3: `faucet doctor` and `faucet plan` never create a local database
//! file (or its directories) just to probe it.
#![cfg(all(feature = "source-csv", feature = "sink-sqlite"))]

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

fn config(dir: &Path, db: &Path) -> String {
    std::fs::write(dir.join("in.csv"), "id,name\n1,a\n2,b\n").unwrap();
    let text = format!(
        r#"version: 1
name: probe
pipeline:
  source: {{ type: csv, config: {{ path: {input} }} }}
  sink: {{ type: sqlite, config: {{ database_url: "sqlite://{db}?mode=rwc", table_name: t, column_mapping: auto_map, create_table: true }} }}
"#,
        input = dir.join("in.csv").display(),
        db = db.display()
    );
    let p = dir.join("p.yaml");
    std::fs::write(&p, text).unwrap();
    p.display().to_string()
}

#[tokio::test]
async fn doctor_does_not_create_the_destination_database_or_its_directory() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("missing-dir").join("out.db");
    let cfg = config(dir.path(), &db);
    run(&["doctor", "--no-env-file", &cfg]).await.unwrap();
    assert!(!db.exists(), "the database file was created by a probe");
    assert!(!db.parent().unwrap().exists(), "its directory was created");
}

#[tokio::test]
async fn plan_with_a_sample_does_not_create_the_destination_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("missing-dir").join("out.db");
    let cfg = config(dir.path(), &db);
    let sample = dir.path().join("sample.jsonl");
    std::fs::write(&sample, "{\"id\":1,\"name\":\"a\"}\n").unwrap();
    run(&[
        "plan",
        "--no-env-file",
        "--sample",
        sample.to_str().unwrap(),
        &cfg,
    ])
    .await
    .unwrap();
    assert!(!db.exists(), "the database file was created by a probe");
    assert!(!db.parent().unwrap().exists(), "its directory was created");
}

#[test]
fn only_an_absent_local_file_destination_is_skipped() {
    use faucet_cli::registry::absent_local_sink_file as absent;
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let there = dir.path().join("there.db");
    std::fs::write(&there, "").unwrap();
    let url = |p: &Path| json!({ "database_url": format!("sqlite://{}?mode=rwc", p.display()) });
    assert_eq!(
        absent("sqlite", &url(&dir.path().join("nope.db"))),
        Some(dir.path().join("nope.db"))
    );
    assert_eq!(absent("sqlite", &url(&there)), None, "an existing file");
    assert_eq!(
        absent("sqlite", &json!({"database_url": "sqlite::memory:"})),
        None
    );
    assert_eq!(
        absent(
            "sqlite",
            &json!({"database_url": "sqlite://x.db?mode=memory"})
        ),
        None
    );
    assert_eq!(
        absent("duckdb", &json!({"database": dir.path().join("d.duckdb")})),
        Some(dir.path().join("d.duckdb"))
    );
    assert_eq!(absent("duckdb", &json!({"database": ":memory:"})), None);
    assert_eq!(absent("postgres", &json!({"connection_url": "x"})), None);
}
