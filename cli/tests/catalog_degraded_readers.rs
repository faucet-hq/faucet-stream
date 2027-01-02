#![cfg(all(
    feature = "catalog",
    feature = "serve-history-postgres",
    feature = "source-csv",
    feature = "sink-jsonl"
))]
//! Every command that reads the catalog store refuses an unreachable one
//! instead of answering from the empty in-memory fallback (#1168, R193): an
//! unreachable Postgres at connect time degrades the store, and a reader that
//! shows its emptiness as an answer (or a state gate that reads "no run in
//! flight" from it) would be wrong. `faucet status` keeps computing health from
//! state and adds a note.

use clap::Parser;
use faucet_cli::cli::Cli;
use faucet_cli::error::CliError;
use std::path::{Path, PathBuf};

/// Nothing listens on port 1.
const UNREACHABLE: &str = "postgres://faucet:hunter2-not-in-output@127.0.0.1:1/faucet";

fn config(dir: &Path) -> PathBuf {
    let path = dir.join("faucet.yaml");
    std::fs::write(
        &path,
        format!(
            "version: 1\nname: orders\ncatalog:\n  url: \"{UNREACHABLE}\"\npipeline:\n  source: {{ type: csv, config: {{ path: \"{d}/in.csv\" }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{d}/out.jsonl\" }} }}\n  state: {{ type: file, config: {{ path: \"{d}/state\" }} }}\nmatrix:\n  - id: a\n",
            d = dir.display()
        ),
    )
    .unwrap();
    std::fs::write(dir.join("in.csv"), "id\n1\n").unwrap();
    path
}

async fn run(args: &[&str]) -> Result<(), CliError> {
    let mut argv = vec!["faucet"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("argv parses");
    Box::pin(faucet_cli::run_command(cli)).await
}

fn assert_refused(what: &str, result: Result<(), CliError>) {
    let err = result.expect_err(what).to_string();
    assert!(
        err.contains("unreachable"),
        "{what}: expected an unreachable-store refusal, got: {err}"
    );
    assert!(
        !err.contains("hunter2"),
        "{what}: the password leaked: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn readers_refuse_an_unreachable_catalog_store() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let c = cfg.to_str().unwrap();
    assert_refused("history", run(&["history", c]).await);
    assert_refused("usage", run(&["usage", "--config", c]).await);
    assert_refused(
        "catalog datasets",
        run(&["catalog", "datasets", "--config", c]).await,
    );
    assert_refused(
        "catalog lineage",
        run(&["catalog", "lineage", "--config", c]).await,
    );
    assert_refused("plan --diff", run(&["plan", c, "--diff"]).await);
}

/// The readers the first test does not reach: `catalog show` and `annotate`
/// (an annotate would otherwise write to the memory fallback and report
/// success), `plan --impact` (an empty answer reads as "no impact"), and both
/// connect sites of `cleanup` (an empty ledger cleans nothing and says so).
#[tokio::test(flavor = "multi_thread")]
async fn more_readers_refuse_an_unreachable_catalog_store() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let c = cfg.to_str().unwrap();
    assert_refused(
        "catalog show",
        run(&["catalog", "show", "abc123", "--config", c]).await,
    );
    assert_refused(
        "catalog annotate",
        run(&[
            "catalog", "annotate", "abc123", "--config", c, "--owner", "team-a",
        ])
        .await,
    );
    assert_refused("plan --impact", run(&["plan", c, "--impact"]).await);
    assert_refused(
        "cleanup (config ledger)",
        run(&["cleanup", "--config", c, "--no-env-file"]).await,
    );
    assert_refused(
        "cleanup (--store)",
        run(&["cleanup", "--store", UNREACHABLE, "--no-env-file"]).await,
    );
}

/// `state set` fails closed: the unreadable history cannot say no run is in
/// flight, and `--force` does not bypass it; the explicit flag does (R3-1).
#[tokio::test(flavor = "multi_thread")]
async fn state_mutations_fail_closed_on_an_unreadable_history() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let c = cfg.to_str().unwrap();
    let base = ["state", "set", c, "--row", "a", "--bookmark", "1", "--yes"];
    let err = run(&base).await.unwrap_err().to_string();
    assert!(err.contains("--ignore-unreadable-history"), "{err}");
    let mut forced = base.to_vec();
    forced.push("--force");
    let err = run(&forced).await.unwrap_err().to_string();
    assert!(
        err.contains("--ignore-unreadable-history"),
        "--force must not bypass an unreadable history: {err}"
    );
    let mut ignoring = base.to_vec();
    ignoring.push("--ignore-unreadable-history");
    run(&ignoring)
        .await
        .expect("the explicit flag proceeds; the lease check still applies");
}

#[tokio::test(flavor = "multi_thread")]
async fn status_notes_the_degraded_history_and_still_computes_health() {
    use faucet_cli::cli::{StateLoadArgs, StatusArgs};
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let report = faucet_cli::commands::status::build(&StatusArgs {
        config: Some(cfg),
        row: None,
        probe: false,
        load: StateLoadArgs {
            params: Default::default(),
            json: false,
            env_file: None,
            no_env_file: true,
            profile: None,
        },
    })
    .await
    .unwrap();
    assert!(
        report
            .notes
            .iter()
            .any(|n| n.contains("run history degraded") && n.contains("not shown")),
        "{:?}",
        report.notes
    );
    assert!(
        !report.rows.is_empty(),
        "health is still computed from state"
    );
}
