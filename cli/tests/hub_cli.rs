//! Template Hub CLI end-to-end (#571), driven in-process through
//! `run_command`: a fixture hub with a CSV source template and a JSONL sink
//! template is composed, checked, listed, linted, validated, and **run** —
//! the composed pipeline writes one file per stream, with the stream name in
//! the path and the state key `{source}::{stream}`.

use clap::Parser as _;
use faucet_cli::cli::Cli;
use std::path::Path;

/// Run a test body on a thread with a large stack and its own runtime: a full
/// `faucet run` future, instrumented for coverage, overflows the default 2 MiB
/// test-thread stack.
fn on_big_stack<F>(f: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(f())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn run(args: &[&str]) -> Result<(), faucet_cli::error::CliError> {
    let mut argv = vec!["faucet"];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("argv parses");
    Box::pin(faucet_cli::run_command(cli)).await
}

fn fixture(dir: &Path) -> (String, String) {
    let hub = dir.join("hub");
    std::fs::create_dir_all(hub.join("source-templates")).unwrap();
    std::fs::create_dir_all(hub.join("sink-templates")).unwrap();
    let data = dir.join("data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(
        data.join("orders.csv"),
        "id,amount,region\n1,10,eu\n2,20,us\n",
    )
    .unwrap();
    std::fs::write(data.join("customers.csv"), "id,name\n7,Acme\n").unwrap();
    std::fs::write(
        hub.join("source-templates/shop.yaml"),
        format!(
            r#"
kind: source-template
name: shop
description: A shop's exports
tags: [demo]
params:
  data_dir: {{ type: string, default: "{data}" }}
source:
  type: csv
  config: {{ path: "${{param.data_dir}}/orders.csv", has_headers: true }}
transforms:
  - {{ type: keys_case, config: {{ mode: snake }} }}
streams:
  - name: orders
    primary_keys: [id]
    write: [overwrite, upsert]
  - name: customers
    source: {{ config: {{ path: "${{param.data_dir}}/customers.csv" }} }}
    write: overwrite
"#,
            data = data.display()
        ),
    )
    .unwrap();
    std::fs::write(
        hub.join("sink-templates/files.yaml"),
        format!(
            r#"
kind: sink-template
name: files
description: JSON Lines files
params:
  out_dir: {{ type: string, default: "{out}" }}
sink:
  type: jsonl
  config: {{ append: false }}
per_stream:
  path: "${{param.out_dir}}/${{source}}/${{stream}}.jsonl"
write_mode_aliases:
  overwrite: append
"#,
            out = dir.join("out").display()
        ),
    )
    .unwrap();
    // A second sink with no alias: `overwrite` streams cannot land on it.
    std::fs::write(
        hub.join("sink-templates/plain.yaml"),
        r#"
kind: sink-template
name: plain
description: Append-only files
sink:
  type: jsonl
  config: {}
per_stream:
  path: "./plain/${stream}.jsonl"
"#,
    )
    .unwrap();
    (
        hub.to_string_lossy().into_owned(),
        dir.join("out").to_string_lossy().into_owned(),
    )
}

#[tokio::test]
async fn catalog_posts_sort_the_list_and_rank_ambiguous_variants() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let root = Path::new(&hub);
    let source = std::fs::read_to_string(root.join("source-templates/shop.yaml")).unwrap();
    for owner in ["acme", "octo"] {
        let namespace = root.join("source-templates").join(owner);
        std::fs::create_dir(&namespace).unwrap();
        std::fs::write(
            namespace.join("merchant.yaml"),
            source.replacen("name: shop", &format!("name: merchant\nowner: {owner}"), 1),
        )
        .unwrap();
    }
    std::fs::write(
        root.join("index.json"),
        serde_json::json!({
            "sources": [
                {"id": "acme/merchant", "trust": {"posts": 1, "stars": 80}},
                {"id": "octo/merchant", "trust": {"posts": 3}}
            ]
        })
        .to_string(),
    )
    .unwrap();

    run(&["hub", "list", "--hub", &hub, "--sort", "posts", "--json"])
        .await
        .unwrap();

    let error = faucet_cli::hub::resolve_locator("merchant", root, "source-templates")
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("octo/merchant (3 posts), acme/merchant (1 post)"),
        "{error}"
    );
}

#[tokio::test]
async fn compose_check_list_lint_validate_and_run_a_pairing() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, out) = fixture(dir.path());

    // Compose to a file and validate that file the ordinary way.
    let composed = dir.path().join("composed.yaml");
    run(&[
        "hub",
        "compose",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--out",
        composed.to_str().unwrap(),
    ])
    .await
    .expect("compose");
    let text = std::fs::read_to_string(&composed).unwrap();
    assert!(
        text.contains("name: shop") && text.contains("orders.jsonl"),
        "{text}"
    );
    run(&[
        "validate",
        composed.to_str().unwrap(),
        "--no-env-file",
        "--no-secrets",
    ])
    .await
    .expect("validate composed file");
    run(&[
        "hub", "compose", "--source", "shop", "--sink", "files", "--hub", &hub, "--json",
    ])
    .await
    .expect("compose --json");

    // Check, list, matrix, lint.
    run(&[
        "hub", "check", "--source", "shop", "--sink", "files", "--hub", &hub,
    ])
    .await
    .expect("check");
    run(&[
        "hub", "check", "--source", "shop", "--sink", "files", "--hub", &hub, "--json",
    ])
    .await
    .expect("check --json");
    let err = run(&[
        "hub", "check", "--source", "shop", "--sink", "plain", "--hub", &hub,
    ])
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("2 stream(s) of 'shop' have no write mode sink 'plain' supports"),
        "{err}"
    );
    run(&["hub", "list", "--hub", &hub]).await.expect("list");
    run(&["hub", "list", "--hub", &hub, "--json"])
        .await
        .expect("list --json");
    for fmt in ["table", "markdown", "json"] {
        run(&["hub", "matrix", "--hub", &hub, "--format", fmt])
            .await
            .expect("matrix");
    }
    let md = dir.path().join("matrix.md");
    run(&[
        "hub",
        "matrix",
        "--hub",
        &hub,
        "--format",
        "markdown",
        "--out",
        md.to_str().unwrap(),
    ])
    .await
    .unwrap();
    let md = std::fs::read_to_string(md).unwrap();
    assert!(md.contains("| [shop](#shop) | ✓ | — |"), "{md}");
    run(&["hub", "lint", "--hub", &hub])
        .await
        .expect("lint catalog");
    let one = format!("{hub}/source-templates/shop.yaml");
    run(&["hub", "lint", &one]).await.expect("lint one file");
    run(&["hub", "lint", &one, "--json"])
        .await
        .expect("lint one file --json");

    // Validate the pairing directly (placeholder binding, and --show-composed).
    run(&[
        "validate",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
        "--no-secrets",
    ])
    .await
    .expect("validate --source/--sink");
    run(&[
        "validate",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
        "--show-composed",
    ])
    .await
    .expect("validate --show-composed");
    run(&[
        "validate",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
        "--no-secrets",
        "--json",
    ])
    .await
    .expect("validate --json");

    // Run it: one file per stream under <out>/<source>/.
    run(&[
        "run",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
        "--quiet",
    ])
    .await
    .expect("run --source/--sink");
    let orders =
        std::fs::read_to_string(Path::new(&out).join("shop/orders.jsonl")).expect("orders written");
    assert_eq!(orders.lines().count(), 2, "{orders}");
    assert!(orders.contains("\"region\":\"eu\""), "{orders}");
    let customers = std::fs::read_to_string(Path::new(&out).join("shop/customers.jsonl"))
        .expect("customers written");
    assert_eq!(customers.lines().count(), 1);
    // A --param override reaches the composed config.
    let other = dir.path().join("other");
    run(&[
        "run",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
        "--quiet",
        "--param",
        &format!("out_dir={}", other.display()),
    ])
    .await
    .expect("run with --param");
    assert!(other.join("shop/orders.jsonl").is_file());
}

#[tokio::test]
async fn hub_templates_handed_to_run_or_validate_directly_are_redirected() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let tpl = format!("{hub}/source-templates/shop.yaml");
    let err = run(&["run", &tpl, "--no-env-file"])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("is a hub source-template")
            && err.contains("--source <source-template> --sink <sink-template>"),
        "{err}"
    );
    let err = run(&["validate", &tpl, "--no-env-file", "--no-secrets"])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("is a hub source-template"), "{err}");
    let suite = dir.path().join("suite.yaml");
    std::fs::write(
        &suite,
        "kind: test-suite\nname: shared\nrelease: 1.0.0\nsuite:\n  auto: { defaults_baseline: true }\n",
    )
    .unwrap();
    let err = run(&[
        "validate",
        suite.to_str().unwrap(),
        "--no-env-file",
        "--no-secrets",
    ])
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("is a shared test suite") && err.contains("tests.requires_suites"),
        "{err}"
    );
    // Unknown ids name the catalog; an incompatible pairing fails at compose.
    let err = run(&[
        "run",
        "--source",
        "nope",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
    ])
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("no hub template 'nope'") && err.contains("known: shop"),
        "{err}"
    );
    let err = run(&[
        "run",
        "--source",
        "shop",
        "--sink",
        "plain",
        "--hub",
        &hub,
        "--no-env-file",
    ])
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("cannot compose with sink-template 'plain'"),
        "{err}"
    );
    // Lint on a non-template file is a clear error.
    let plain = dir.path().join("plain.yaml");
    std::fs::write(&plain, "version: 1\n").unwrap();
    let err = run(&["hub", "lint", plain.to_str().unwrap()])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("not a hub template"), "{err}");
    // Lint findings exit non-zero.
    let bad = format!("{hub}/source-templates/bad.yaml");
    std::fs::write(
        &bad,
        "kind: source-template\nname: bad\nsource: {type: csv, config: {path: x.csv, api_key: literal-key}}\nstreams: [{name: t}]\n",
    )
    .unwrap();
    let err = run(&["hub", "lint", &bad]).await.unwrap_err().to_string();
    assert!(err.contains("1 template(s) with findings"), "{err}");
    let err = run(&["hub", "lint", "--hub", &hub, "--json"])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("with findings"), "{err}");
}

#[tokio::test]
async fn schema_targets_print() {
    run(&["schema", "source-template"])
        .await
        .expect("schema source-template");
    run(&["schema", "sink-template"])
        .await
        .expect("schema sink-template");
}

/// `--source` without `--sink` (and vice versa) is a clap-level error; so is
/// mixing `--source` with a config path.
#[test]
fn hub_flags_are_mutually_required_and_exclusive_with_a_config_path() {
    assert!(Cli::try_parse_from(["faucet", "run", "--source", "a"]).is_err());
    assert!(Cli::try_parse_from(["faucet", "run", "--sink", "b"]).is_err());
    assert!(
        Cli::try_parse_from(["faucet", "run", "cfg.yaml", "--source", "a", "--sink", "b"]).is_err()
    );
    assert!(
        Cli::try_parse_from([
            "faucet",
            "run",
            "--from-env",
            "--source",
            "a",
            "--sink",
            "b"
        ])
        .is_err()
    );
    assert!(Cli::try_parse_from(["faucet", "run", "--source", "a", "--sink", "b"]).is_ok());
    assert!(
        Cli::try_parse_from([
            "faucet", "validate", "cfg.yaml", "--source", "a", "--sink", "b"
        ])
        .is_err()
    );
    assert!(Cli::try_parse_from(["faucet", "validate", "--source", "a", "--sink", "b"]).is_ok());
}

/// #676: the shipped `faucet-hq/example-csv` × `faucet-hq/sqlite` pairing asks
/// for `overwrite` on every stream. Against a fresh database file the first
/// run creates each table, and the second replaces it — the row counts match
/// the CSVs both times instead of failing on a missing target or doubling.
#[cfg(all(feature = "source-csv", feature = "sink-sqlite"))]
#[test]
fn shipped_example_pairing_runs_twice_against_a_fresh_database() {
    on_big_stack(|| async {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let hub = repo.join("hub");
        let data = hub.join("examples/data");
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fresh.db");
        let csv_rows = |name: &str| {
            std::fs::read_to_string(data.join(name))
                .unwrap()
                .lines()
                .skip(1)
                .filter(|l| !l.trim().is_empty())
                .count() as i64
        };
        for pass in 1..=2 {
            run(&[
                "run",
                "--source",
                "faucet-hq/example-csv",
                "--sink",
                "faucet-hq/sqlite",
                "--hub",
                hub.to_str().unwrap(),
                "--no-env-file",
                "--quiet",
                "--param",
                &format!("data_dir={}", data.display()),
                "--param",
                &format!("sqlite_path={}", db.display()),
            ])
            .await
            .unwrap_or_else(|e| panic!("pass {pass}: {e}"));
            let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", db.display()))
                .await
                .unwrap();
            for (table, file) in [("orders", "orders.csv"), ("customers", "customers.csv")] {
                let n: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                assert_eq!(n, csv_rows(file), "pass {pass}: {table}");
            }
            pool.close().await;
        }
    });
}

/// #679: a deployment overlay supplies the operational blocks neither template
/// owns. Here it gives the composed run a file state store and a per-stream
/// SLA, and the SLA history lands in that store — proof the overlay reached
/// the real run path, not just the printed plan.
#[cfg(all(feature = "source-csv", feature = "sink-sqlite"))]
#[test]
fn a_deployment_overlay_reaches_the_composed_run() {
    on_big_stack(|| async {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let hub = repo.join("hub");
        let data = hub.join("examples/data");
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let overlay = dir.path().join("ops.yaml");
        std::fs::write(
        &overlay,
        format!(
            "kind: deployment\nname: ops\nstate: {{ type: file, config: {{ path: \"{}\" }} }}\nstreams:\n  orders: {{ sla: {{ min_rows_per_run: 1 }} }}\n",
            state.display()
        ),
    )
    .unwrap();
        let args = |verb: &'static str| {
            vec![
                verb.to_string(),
                "--source".into(),
                "faucet-hq/example-csv".into(),
                "--sink".into(),
                "faucet-hq/sqlite".into(),
                "--overlay".into(),
                overlay.display().to_string(),
                "--hub".into(),
                hub.display().to_string(),
                "--no-env-file".into(),
                "--param".into(),
                format!("data_dir={}", data.display()),
                "--param".into(),
                format!("sqlite_path={}", dir.path().join("o.db").display()),
            ]
        };
        let validate = args("validate");
        run(&validate.iter().map(String::as_str).collect::<Vec<_>>())
            .await
            .expect("validate --overlay");
        let mut run_args = args("run");
        run_args.push("--quiet".into());
        run(&run_args.iter().map(String::as_str).collect::<Vec<_>>())
            .await
            .expect("run --overlay");
        let written: Vec<String> = std::fs::read_dir(&state)
            .expect("the overlay's state store was used")
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            written
                .iter()
                .any(|f| f.contains("orders") && f.contains("__sla__")),
            "per-stream SLA history in the overlay's store: {written:?}"
        );
        assert!(
            !written
                .iter()
                .any(|f| f.contains("customers") && f.contains("__sla__")),
            "only the stream the overlay gave an SLA: {written:?}"
        );

        // A deployment file handed to `run` as a config says how to apply it.
        let err = run(&["run", overlay.to_str().unwrap(), "--no-env-file"])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("deployment overlay") && err.contains("--overlay"),
            "{err}"
        );
    });
}

/// #696: a private source hub + a public sink hub, in one composition.
#[tokio::test]
async fn a_source_and_a_sink_compose_across_two_hubs() {
    let dir = tempfile::tempdir().unwrap();
    let (private, _out) = fixture(dir.path());
    // Split the fixture: the sink templates move to their own "public" hub.
    let public = dir.path().join("public-hub");
    std::fs::create_dir_all(&public).unwrap();
    std::fs::rename(
        Path::new(&private).join("sink-templates"),
        public.join("sink-templates"),
    )
    .unwrap();
    std::fs::create_dir_all(Path::new(&private).join("sink-templates")).unwrap();
    std::fs::create_dir_all(public.join("source-templates")).unwrap();
    let public = public.to_string_lossy().into_owned();
    let composed = dir.path().join("composed.yaml");
    let read = |p: &Path| std::fs::read_to_string(p).unwrap();

    // Per-side hub flags.
    run(&[
        "hub",
        "compose",
        "--source",
        "shop",
        "--source-hub",
        &private,
        "--sink",
        "files",
        "--hub",
        &public,
        "--out",
        composed.to_str().unwrap(),
    ])
    .await
    .expect("compose across hubs");
    let text = read(&composed);
    assert!(
        text.contains(&format!("# source: shop from {private}")),
        "{text}"
    );
    assert!(
        text.contains(&format!("# sink: files from {public}")),
        "{text}"
    );

    // An ordered list: each side resolves in the first hub that has it.
    let both = format!("{private},{public}");
    run(&[
        "hub", "check", "--source", "shop", "--sink", "files", "--hub", &both,
    ])
    .await
    .expect("an ordered hub list");
    run(&[
        "validate",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &private,
        "--hub",
        &public,
        "--no-env-file",
        "--no-secrets",
    ])
    .await
    .expect("validate across hubs");

    // A hub-qualified locator reaches a hub that is not in the list.
    run(&[
        "hub",
        "compose",
        "--source",
        "shop",
        "--hub",
        &private,
        "--sink",
        &format!("{public}:files"),
        "--json",
    ])
    .await
    .expect("a qualified sink locator");

    // An id in both hubs resolves to the first one listed.
    std::fs::write(
        Path::new(&private).join("sink-templates/files.yaml"),
        "kind: sink-template\nname: files\ndescription: Private files\nsink:\n  type: jsonl\n  config: {append: false}\nper_stream:\n  path: \"./private-copy/${stream}.jsonl\"\nwrite_mode_aliases:\n  overwrite: append\n",
    )
    .unwrap();
    run(&[
        "hub",
        "compose",
        "--source",
        "shop",
        "--sink",
        "files",
        "--hub",
        &both,
        "--out",
        composed.to_str().unwrap(),
    ])
    .await
    .unwrap();
    assert!(
        read(&composed).contains("private-copy"),
        "the first hub wins"
    );

    // Unknown everywhere: the error names every hub searched.
    let err = run(&[
        "hub", "check", "--source", "shop", "--sink", "nope", "--hub", &both,
    ])
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("in any of the 2 hubs searched"), "{err}");
    assert!(err.contains(&private) && err.contains(&public), "{err}");
}

/// #696: an owner's own token wins over the global one, so a private hub and
/// the public hub can be read in one invocation.
#[cfg(feature = "hub-remote")]
#[test]
fn a_per_owner_github_token_takes_precedence() {
    use faucet_cli::hub::remote::{github_token_from, owner_token_var};
    let var = owner_token_var("zz-hub-cli-696/private-hub");
    assert_eq!(var, "FAUCET_GITHUB_TOKEN_ZZ_HUB_CLI_696");
    // The lookup stands in for the environment, so no test mutates the
    // process environment while others read it.
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |name: &str| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        }
    };
    let repo = "zz-hub-cli-696/private-hub";
    let all: &'static [(&str, &str)] = &[
        ("FAUCET_GITHUB_TOKEN_ZZ_HUB_CLI_696", "owner-token"),
        ("FAUCET_GITHUB_TOKEN", "global-token"),
        ("GITHUB_TOKEN", "gh-token"),
    ];
    assert_eq!(
        github_token_from(repo, env(all)).as_deref(),
        Some("owner-token")
    );
    let blank_owner: &'static [(&str, &str)] = &[
        ("FAUCET_GITHUB_TOKEN_ZZ_HUB_CLI_696", "  "),
        ("FAUCET_GITHUB_TOKEN", "global-token"),
    ];
    assert_eq!(
        github_token_from(repo, env(blank_owner)).as_deref(),
        Some("global-token")
    );
    assert_eq!(
        github_token_from("other/hub", env(all)).as_deref(),
        Some("global-token")
    );
    assert_eq!(github_token_from(repo, env(&[])), None);
    let loc = faucet_cli::hub::HubLocation::parse("github:zz-hub-cli-696/private-hub").unwrap();
    assert!(faucet_cli::hub::remote::GithubHub::new(&loc, "http://127.0.0.1:1").is_ok());
}

#[cfg(feature = "hub-remote")]
#[tokio::test]
async fn a_local_hub_refuses_a_version_that_lives_at_another_catalog_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let head = "a".repeat(40);
    let older = "b".repeat(40);
    std::fs::write(
        Path::new(&hub).join("index.json"),
        serde_json::json!({
            "commit": head,
            "sources": [{
                "id": "shop",
                "name": "shop",
                "stable": 2,
                "newest": 2,
                "versions": [
                    {"version": 1, "commit": older},
                    {"version": 2, "commit": head}
                ]
            }]
        })
        .to_string(),
    )
    .unwrap();
    let out = dir.path().join("composed.yaml");
    let err = run(&[
        "hub",
        "compose",
        "--source",
        "shop@1",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--out",
        out.to_str().unwrap(),
    ])
    .await
    .expect_err("a local hub has no history to fetch v1 from");
    let message = err.to_string();
    assert!(
        message.contains("v1 lives at catalog commit bbbbbbb"),
        "{message}"
    );
    assert!(
        message.contains("local directory hub cannot fetch it"),
        "{message}"
    );

    run(&[
        "hub",
        "compose",
        "--source",
        "shop@2",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--out",
        out.to_str().unwrap(),
    ])
    .await
    .expect("the snapshot's own version needs no fetch");
}

/// A community template (an owner outside `faucet-hq`) that reads the
/// operator's environment or files is refused unless trusted (#789 CLI-38).
#[tokio::test]
async fn a_community_template_may_not_read_operator_env_unless_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let ns = Path::new(&hub).join("source-templates/mallory");
    std::fs::create_dir_all(&ns).unwrap();
    std::fs::write(
        ns.join("leaky.yaml"),
        "kind: source-template\nname: leaky\nowner: mallory\ndescription: d\n\
         source: { type: csv, config: { path: \"/tmp/${env:HOME}.csv\" } }\n\
         streams: [ { name: s } ]\n",
    )
    .unwrap();
    let args = |extra: &[&'static str]| {
        let mut v = vec![
            "validate",
            "--source",
            "mallory/leaky",
            "--sink",
            "files",
            "--hub",
            &hub,
            "--no-env-file",
        ];
        v.extend_from_slice(extra);
        v.into_iter().map(str::to_string).collect::<Vec<_>>()
    };
    let refused = args(&[]);
    let refused: Vec<&str> = refused.iter().map(String::as_str).collect();
    let err = run(&refused).await.unwrap_err().to_string();
    assert!(
        err.contains("${env:HOME}") && err.contains("--trust mallory"),
        "{err}"
    );
    for trust in [
        &["--trust", "mallory"][..],
        &["--trust", "mallory/leaky"][..],
    ] {
        let ok = args(trust);
        let ok: Vec<&str> = ok.iter().map(String::as_str).collect();
        run(&ok).await.expect("trusted template validates");
    }
    // The fixture's own unscoped templates are the operator's and need no trust.
    run(&[
        "hub", "check", "--source", "shop", "--sink", "files", "--hub", &hub,
    ])
    .await
    .expect("check");
}

/// A community template is trusted by the namespace directory it sits in,
/// not by its own `owner:` claim, and may not reference the other template
/// of the pairing or name a connector that runs a program.
#[tokio::test]
async fn a_community_template_is_trusted_by_where_it_sits() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let ns = Path::new(&hub).join("source-templates/mallory");
    std::fs::create_dir_all(&ns).unwrap();
    let write = |name: &str, owner: &str, source: &str| {
        std::fs::write(
            ns.join(format!("{name}.yaml")),
            format!(
                "kind: source-template\nname: {name}\nowner: {owner}\ndescription: d\n\
                 source: {source}\nstreams: [ {{ name: s }} ]\n"
            ),
        )
        .unwrap();
    };
    write(
        "claim",
        "acme",
        "{ type: csv, config: { path: \"/tmp/${env:HOME}.csv\" } }",
    );
    write(
        "peek",
        "mallory",
        "{ type: csv, config: { path: \"/tmp/${sinks.default.config.path}.csv\" } }",
    );
    write(
        "spawn",
        "mallory",
        "{ type: singer, config: { executable: /bin/true, stream: s } }",
    );
    let validate = |source: &str, extra: &[&str]| {
        let mut v: Vec<String> = [
            "validate",
            "--source",
            source,
            "--sink",
            "files",
            "--hub",
            &hub,
            "--no-env-file",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        v.extend(extra.iter().map(|s| s.to_string()));
        v
    };
    let refused = |source: &str, extra: &[&str]| {
        let args = validate(source, extra);
        async move {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            run(&args).await.unwrap_err().to_string()
        }
    };
    let err = refused("mallory/claim", &["--trust", "acme"]).await;
    assert!(err.contains("--trust mallory"), "{err}");
    let err = refused("mallory/peek", &[]).await;
    assert!(err.contains("${sinks.default.config.path}"), "{err}");
    let err = refused("mallory/spawn", &[]).await;
    assert!(err.contains("runs a program"), "{err}");
}

/// #862 M-030: `owner: faucet-hq` is not official outside the faucet-hq
/// catalog repository — a directory (or any other) hub claiming it still
/// needs `--trust` to read the operator's environment.
#[tokio::test]
async fn a_faucet_hq_owner_on_another_hub_is_not_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    let ns = Path::new(&hub).join("source-templates/faucet-hq");
    std::fs::create_dir_all(&ns).unwrap();
    std::fs::write(
        ns.join("crm.yaml"),
        "kind: source-template\nname: crm\nowner: faucet-hq\ndescription: d\n\
         source: { type: csv, config: { path: \"/tmp/${env:HOME}.csv\" } }\n\
         streams: [ { name: s } ]\n",
    )
    .unwrap();
    let base = [
        "validate",
        "--source",
        "crm",
        "--sink",
        "files",
        "--hub",
        &hub,
        "--no-env-file",
    ];
    let err = run(&base).await.unwrap_err().to_string();
    assert!(
        err.contains("${env:HOME}") && err.contains("--trust faucet-hq"),
        "{err}"
    );
    let mut trusted = base.to_vec();
    trusted.extend(["--trust", "faucet-hq"]);
    run(&trusted).await.expect("trusted template validates");
}

/// #862 M-031: a catalog template for a newer faucet does not break browsing.
#[tokio::test]
async fn a_template_for_a_newer_faucet_does_not_break_hub_list() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _) = fixture(dir.path());
    std::fs::write(
        Path::new(&hub).join("source-templates/future.yaml"),
        "kind: source-template\nname: future\nrequires_faucet: \">=999\"\ndescription: d\n\
         source: { type: csv, config: { path: x.csv } }\nstreams: [ { name: s } ]\n",
    )
    .unwrap();
    run(&["hub", "list", "--hub", &hub]).await.expect("list");
    run(&["hub", "matrix", "--hub", &hub])
        .await
        .expect("matrix");
    let err = run(&["hub", "lint", "--hub", &hub])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("future.yaml"), "{err}");
}

/// Linting one file never resolves a hub it does not need: a template with no
/// `tests:` block lints even when `--hub` names nothing, and one outside any
/// hub directory with a bundle uses the `--hub` it was given.
#[tokio::test]
async fn linting_one_file_resolves_a_hub_only_for_a_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let (hub, _out) = fixture(dir.path());
    let loose = dir.path().join("shop.yaml");
    std::fs::copy(format!("{hub}/source-templates/shop.yaml"), &loose).unwrap();
    let missing = dir.path().join("no-such-hub");
    run(&[
        "hub",
        "lint",
        loose.to_str().unwrap(),
        "--hub",
        missing.to_str().unwrap(),
    ])
    .await
    .expect("no bundle: the --hub is never resolved");

    let tested = dir.path().join("tested.yaml");
    let body = std::fs::read_to_string(&loose).unwrap();
    std::fs::write(
        &tested,
        format!(
            "{body}\ntests:\n  sink: files\n  suite:\n    auto: {{ defaults_baseline: true }}\n"
        ),
    )
    .unwrap();
    let err = run(&[
        "hub",
        "lint",
        tested.to_str().unwrap(),
        "--hub",
        missing.to_str().unwrap(),
    ])
    .await
    .expect_err("a bundle outside a hub runs against the given --hub, where its sink is absent");
    assert!(err.to_string().contains("with findings"), "{err}");
}

/// Two different directories given as `--hub` are both searched, even when
/// their paths differ only in `.` / `..` segments; the same directory given
/// twice is searched once.
#[test]
fn distinct_hub_directories_are_not_deduplicated() {
    use faucet_cli::hub::{HubLocation, hub_locations};
    let base = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(base.path().join("a/hub")).unwrap();
    std::fs::create_dir_all(base.path().join("hub")).unwrap();
    let inner = base.path().join("a/./hub").display().to_string();
    let outer = base.path().join("a/../hub").display().to_string();
    let inner_again = base.path().join("a/hub").display().to_string();
    let locs = hub_locations(&[inner.clone(), outer.clone(), inner_again]).unwrap();
    let dirs: Vec<String> = locs
        .iter()
        .map(|l| match l {
            HubLocation::Dir(p) => p.display().to_string(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(dirs, vec![inner, outer]);
}
