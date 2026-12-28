//! End-to-end: a base + overlay + `--profile` composes correctly through the
//! `faucet` binary.

use assert_cmd::Command;
use predicates::prelude::*;
use std::fs;

fn faucet() -> Command {
    Command::cargo_bin("faucet").expect("faucet binary builds")
}

const PROFILE_CASES: [(Option<&str>, &[&str], &str); 4] = [
    (None, &[], "from-file.jsonl"),
    (Some("process"), &[], "from-process.jsonl"),
    (Some("process"), &["--profile", "flag"], "from-flag.jsonl"),
    (None, &["--no-env-file"], "base.jsonl"),
];

fn profile_fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("input.jsonl"), "{\"id\":1}\n").unwrap();
    fs::write(dir.path().join(".env"), "FAUCET_PROFILE=file\n").unwrap();
    fs::write(
        dir.path().join("app.yaml"),
        r#"version: 1
pipeline:
  source: { type: file, config: { path: input.jsonl } }
  sink: { type: file, config: { path: base.jsonl } }
profiles:
  file: { pipeline: { sink: { config: { path: from-file.jsonl } } } }
  process: { pipeline: { sink: { config: { path: from-process.jsonl } } } }
  flag: { pipeline: { sink: { config: { path: from-flag.jsonl } } } }
"#,
    )
    .unwrap();
    dir
}

fn profile_command(dir: &tempfile::TempDir, process: Option<&str>) -> Command {
    let mut cmd = faucet();
    cmd.current_dir(dir.path()).env_clear();
    if let Some(profile) = process {
        cmd.env("FAUCET_PROFILE", profile);
    }
    cmd
}

#[test]
fn loaded_env_file_profile_matches_preview_and_run() {
    let dir = profile_fixture();
    for (process, flags, expected) in PROFILE_CASES {
        let command = || profile_command(&dir, process);
        command()
            .args(["validate", "app.yaml", "--show-composed"])
            .args(flags)
            .assert()
            .success()
            .stdout(predicate::str::contains(format!("path: {expected}")));
        command()
            .args(["validate", "app.yaml"])
            .args(flags)
            .assert()
            .success();
        command()
            .args(["run", "app.yaml"])
            .args(flags)
            .assert()
            .success();
        assert_eq!(
            fs::read_to_string(dir.path().join(expected)).unwrap(),
            "{\"id\":1}\n"
        );
    }
}

#[cfg(all(feature = "policy", feature = "contract"))]
#[test]
fn policy_uses_the_loaded_env_file_profile_as_fallback() {
    let dir = profile_fixture();
    fs::write(
        dir.path().join("policy.yaml"),
        r#"version: 1
extends: ./app.yaml
pipeline:
  contract:
    version: "1"
    fields: [{ name: id, type: integer }]
  sink:
    attributes: { residency: eu, profile_output: base.jsonl }
policy:
  classifications: [{ label: identifier, fields: [id] }]
  rules:
    - name: identifier-residency
      when: { label: identifier }
      require: { residency: [eu] }
profiles:
  file:
    pipeline:
      sink:
        attributes: { residency: us, profile_output: from-file.jsonl }
  process:
    pipeline:
      sink:
        attributes: { profile_output: from-process.jsonl }
  flag:
    pipeline:
      sink:
        attributes: { profile_output: from-flag.jsonl }
"#,
    )
    .unwrap();

    for (process, flags, expected) in PROFILE_CASES {
        let output = profile_command(&dir, process)
            .args(["policy", "policy.yaml", "--json"])
            .args(flags)
            .output()
            .unwrap();
        let expected_violations = usize::from(expected == "from-file.jsonl");
        assert_eq!(
            output.status.code(),
            Some(expected_violations as i32),
            "{}",
            String::from_utf8_lossy(&output.stderr),
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["rows"][0]["attributes"]["profile_output"], expected);
        assert_eq!(report["violations"], expected_violations);
        if expected_violations == 1 {
            assert_eq!(
                report["rows"][0]["violations"][0]["rule"],
                "identifier-residency"
            );
        }
    }
}

#[test]
fn run_with_profile_selects_overlay_sink() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("in.csv");
    fs::write(&data, "id,name\n1,alice\n2,bob\n").unwrap();

    fs::write(
        dir.path().join("base.yaml"),
        format!(
            "version: 1\nname: composed\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: jsonl, config: {{ path: {dev} }} }}\nprofiles:\n  prod:\n    pipeline:\n      sink: {{ config: {{ path: {prod} }} }}\n",
            csv = data.display(),
            dev = dir.path().join("dev.jsonl").display(),
            prod = dir.path().join("prod.jsonl").display(),
        ),
    )
    .unwrap();
    let app = dir.path().join("app.yaml");
    fs::write(&app, "extends: ./base.yaml\n").unwrap();

    faucet()
        .args(["run", app.to_str().unwrap(), "--profile", "prod"])
        .assert()
        .success();

    assert!(
        dir.path().join("prod.jsonl").exists(),
        "prod overlay sink must be written"
    );
    assert!(
        !dir.path().join("dev.jsonl").exists(),
        "base sink must NOT be written when prod selected"
    );
}

#[test]
fn env_profile_is_honored_and_flag_overrides_it() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("in.csv");
    fs::write(&data, "id\n1\n").unwrap();
    fs::write(
        dir.path().join("p.yaml"),
        format!(
            "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: {csv} }} }}\n  sink: {{ type: jsonl, config: {{ path: {base} }} }}\nprofiles:\n  dev: {{ pipeline: {{ sink: {{ config: {{ path: {dev} }} }} }} }}\n  prod: {{ pipeline: {{ sink: {{ config: {{ path: {prod} }} }} }} }}\n",
            csv = data.display(),
            base = dir.path().join("base.jsonl").display(),
            dev = dir.path().join("dev.jsonl").display(),
            prod = dir.path().join("prod.jsonl").display(),
        ),
    )
    .unwrap();
    let p = dir.path().join("p.yaml");

    // FAUCET_PROFILE=dev (no flag) → dev.jsonl
    faucet()
        .args(["run", p.to_str().unwrap()])
        .env("FAUCET_PROFILE", "dev")
        .assert()
        .success();
    assert!(dir.path().join("dev.jsonl").exists());

    // --profile prod overrides FAUCET_PROFILE=dev → prod.jsonl, NOT dev.jsonl.
    // Remove dev.jsonl first so its non-recreation proves the env var was suppressed.
    fs::remove_file(dir.path().join("dev.jsonl")).unwrap();
    faucet()
        .args(["run", p.to_str().unwrap(), "--profile", "prod"])
        .env("FAUCET_PROFILE", "dev")
        .assert()
        .success();
    assert!(
        dir.path().join("prod.jsonl").exists(),
        "prod overlay must be written"
    );
    assert!(
        !dir.path().join("dev.jsonl").exists(),
        "dev sink must NOT be written — --profile prod overrides FAUCET_PROFILE=dev"
    );
}

#[test]
fn show_composed_prints_merged_config_with_profile_applied() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("base.yaml"),
        "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: base.jsonl } }\nprofiles:\n  prod:\n    pipeline:\n      sink: { config: { path: prod.jsonl } }\n",
    )
    .unwrap();
    let app = dir.path().join("app.yaml");
    fs::write(&app, "extends: ./base.yaml\n").unwrap();

    faucet()
        .args([
            "validate",
            app.to_str().unwrap(),
            "--profile",
            "prod",
            "--show-composed",
            "--no-secrets",
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("prod.jsonl")) // profile applied
        .stdout(predicates::str::contains("base.jsonl").not()) // base sink overridden
        .stdout(predicates::str::contains("profiles:").not()) // metadata stripped
        .stdout(predicates::str::contains("extends:").not());
}

#[test]
fn show_composed_rejects_malformed_yaml_and_json() {
    let dir = tempfile::tempdir().unwrap();
    for (name, body) in [
        ("raw.yaml", "pipeline: ["),
        ("raw.json", r#"{"pipeline": "#),
        ("composed.yaml", "profiles: { dev: {} }\npipeline: ["),
        ("composed.json", r#"{"profiles": {"dev": {}}, "pipeline": "#),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, body).unwrap();
        faucet()
            .current_dir(dir.path())
            .args(["validate", "--no-env-file", "--show-composed"])
            .arg(&path)
            .env_remove("FAUCET_PROFILE")
            .assert()
            .failure()
            .stdout("")
            .stderr(predicates::str::contains(format!(
                "failed to parse config '{}'",
                path.display()
            )));
    }
}

#[test]
fn show_composed_preserves_plain_text_and_leaves_directives_unresolved() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raw.yaml");
    let body = "# retained comment\npipeline: { arbitrary: '${env:FAUCET_TEST_PREVIEW_VALUE}' }\n";
    fs::write(&path, body).unwrap();
    faucet()
        .current_dir(dir.path())
        .args(["validate", "--no-env-file", "--show-composed"])
        .arg(&path)
        .env_remove("FAUCET_PROFILE")
        .env_remove("FAUCET_TEST_PREVIEW_VALUE")
        .assert()
        .success()
        .stdout(body);
}

#[test]
fn shipped_compose_example_validates_under_each_profile() {
    let app = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/compose/app.yaml");
    for profile in ["dev", "prod"] {
        faucet()
            .args([
                "validate",
                app.to_str().unwrap(),
                "--profile",
                profile,
                "--no-secrets",
            ])
            .assert()
            .success();
    }
}

#[test]
fn unknown_profile_fails_clearly() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("p.yaml"),
        "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\nprofiles:\n  dev: {}\n",
    )
    .unwrap();
    faucet()
        .args([
            "validate",
            dir.path().join("p.yaml").to_str().unwrap(),
            "--profile",
            "staging",
            "--no-secrets",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("unknown profile 'staging'"));
}
