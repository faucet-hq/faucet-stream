//! #1168 R251: a closed stdout pipe (`faucet run ... | head -0`) stops the run
//! before the page is checkpointed. When that is the only failure the process
//! exits 0 quietly; `--output json` must not panic on the closed pipe.
#![cfg(all(feature = "source-file", feature = "sink-stdout"))]

use assert_cmd::Command;
use std::io::Write as _;
use std::process::Stdio;

fn config(dir: &std::path::Path) -> std::path::PathBuf {
    let data = dir.join("in.jsonl");
    let mut f = std::fs::File::create(&data).unwrap();
    for i in 0..2000 {
        writeln!(f, r#"{{"id": {i}, "pad": "{}"}}"#, "x".repeat(200)).unwrap();
    }
    let cfg = dir.join("faucet.yaml");
    std::fs::write(
        &cfg,
        format!(
            "version: 1\nname: closed\npipeline:\n  source:\n    type: file\n    config: {{ path: {} }}\n  sink:\n    type: stdout\n    config: {{}}\n",
            data.display()
        ),
    )
    .unwrap();
    cfg
}

/// Run `faucet` with its stdout reader already gone and return (exit code, stderr).
fn run_with_closed_stdout(args: &[&str], cfg: &std::path::Path) -> (Option<i32>, String) {
    let bin = Command::cargo_bin("faucet").unwrap();
    let mut cmd = std::process::Command::new(bin.get_program());
    cmd.arg("run")
        .arg(cfg)
        .args(args)
        .arg("--no-env-file")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    drop(child.stdout.take()); // the reader exits at once: every write is EPIPE
    let out = child.wait_with_output().unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_closed_stdout_pipe_is_a_quiet_stop() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let (code, stderr) = run_with_closed_stdout(&[], &cfg);
    assert_eq!(
        code,
        Some(0),
        "the only failure was a closed consumer: {stderr}"
    );
    assert!(!stderr.contains("panicked"), "{stderr}");
}

#[test]
fn json_output_survives_a_closed_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let (code, stderr) = run_with_closed_stdout(&["--output", "json"], &cfg);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(!stderr.contains("failed printing to stdout"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}
