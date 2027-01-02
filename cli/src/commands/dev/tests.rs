use super::*;
use serde_json::json;

/// The run waits for the burst to end, so a save inside the debounce
/// window is never dropped (#789 CLI-156).
#[tokio::test]
async fn the_debounce_waits_for_the_last_save() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let sender = tokio::spawn(async move {
        for _ in 0..3 {
            tx.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tx
    });
    let start = Instant::now();
    assert!(wait_quiet(&mut rx, Duration::from_millis(80)).await);
    assert!(
        start.elapsed() >= Duration::from_millis(100),
        "{:?}",
        start.elapsed()
    );
    let tx = sender.await.unwrap();
    drop(tx);
    assert!(!wait_quiet(&mut rx, Duration::from_millis(80)).await);
}

#[test]
fn diff_records_detects_add_remove_keep() {
    let prev = vec![json!({"a": 1}), json!({"a": 2})];
    let curr = vec![json!({"a": 2}), json!({"a": 3})];
    let d = diff_records(&prev, &curr);
    assert_eq!(d.kept, 1);
    assert_eq!(d.added.len(), 1);
    assert_eq!(d.removed.len(), 1);
    assert!(d.added[0].contains("\"a\":3"));
    assert!(d.removed[0].contains("\"a\":1"));
}

#[test]
fn diff_records_counts_duplicates_so_the_totals_add_up() {
    let prev = vec![json!({"a": 1}), json!({"a": 1}), json!({"a": 2})];
    let curr = vec![
        json!({"a": 1}),
        json!({"a": 2}),
        json!({"a": 2}),
        json!({"a": 2}),
    ];
    let d = diff_records(&prev, &curr);
    // a=1: two before, one now (one removed, one kept); a=2: one before, three
    // now (two added, one kept).
    assert_eq!((d.kept, d.added.len(), d.removed.len()), (2, 2, 1));
    assert_eq!(d.kept + d.added.len(), curr.len());
    assert_eq!(d.kept + d.removed.len(), prev.len());
    assert_eq!(diff_records(&curr, &curr).added.len(), 0);
}

#[test]
fn referenced_paths_extracts_extends_and_include() {
    let dir = Path::new("/cfg");
    let text = "extends: base.yaml\npipeline:\n  source: !include src.yaml\n";
    let paths = referenced_paths(dir, text);
    assert!(paths.contains(&PathBuf::from("/cfg/base.yaml")));
    assert!(paths.contains(&PathBuf::from("/cfg/src.yaml")));
}

#[test]
fn referenced_paths_handles_extends_list() {
    let dir = Path::new("/cfg");
    let text = "extends:\n  - base1.yaml\n  - base2.yaml\nname: x\n";
    let paths = referenced_paths(dir, text);
    assert!(paths.contains(&PathBuf::from("/cfg/base1.yaml")));
    assert!(paths.contains(&PathBuf::from("/cfg/base2.yaml")));
}

#[test]
fn should_refire_respects_min_gap() {
    let now = Instant::now();
    assert!(should_refire(None, now, Duration::from_millis(100)));
    assert!(!should_refire(Some(now), now, Duration::from_millis(100)));
    assert!(should_refire(
        Some(now - Duration::from_millis(200)),
        now,
        Duration::from_millis(100)
    ));
}

#[tokio::test]
async fn a_live_sample_reads_at_most_the_limit_from_the_real_source() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("in.csv"), "id\n1\n2\n3\n4\n").unwrap();
    let cfg = dir.path().join("p.yaml");
    std::fs::write(
            &cfg,
            format!(
                "version: 1\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\n",
                dir.path().join("in.csv").display()
            ),
        )
        .unwrap();
    let args = DevArgs {
        config: cfg,
        row: None,
        sample: None,
        live: true,
        limit: 2,
        once: true,
        debounce_ms: 300,
        profile: None,
    };
    let records = live_sample(&args).await.unwrap();
    assert_eq!(records.len(), 2, "{records:?}");
    run(args).await.expect("faucet dev --live --once");
}

#[tokio::test]
async fn run_once_produces_output_offline() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("p.yaml");
    std::fs::write(
            &cfg,
            "version: 1\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\n",
        )
        .unwrap();
    let args = DevArgs {
        config: cfg,
        row: None,
        sample: None,
        live: false,
        limit: 10,
        once: true,
        debounce_ms: 300,
        profile: None,
    };
    let (out, err, _dlq) = run_once(&args, &[json!({"a": 1})]).await.unwrap();
    assert_eq!(out.len(), 1);
    assert!(err.is_none());
}

#[test]
fn is_change_truth_table() {
    use notify_fs::EventKind;
    use notify_fs::event::{
        AccessKind, AccessMode, CreateKind, ModifyKind, RemoveKind, RenameMode,
    };
    for kind in [
        EventKind::Access(AccessKind::Open(AccessMode::Any)),
        EventKind::Access(AccessKind::Read),
        EventKind::Access(AccessKind::Close(AccessMode::Read)),
        EventKind::Access(AccessKind::Open(AccessMode::Read)),
    ] {
        assert!(!is_change(&kind), "{kind:?} must not retrigger");
    }
    for kind in [
        EventKind::Access(AccessKind::Close(AccessMode::Write)),
        EventKind::Create(CreateKind::File),
        EventKind::Modify(ModifyKind::Data(notify_fs::event::DataChange::Any)),
        EventKind::Modify(ModifyKind::Name(RenameMode::To)),
        EventKind::Remove(RemoveKind::File),
        EventKind::Any,
        EventKind::Other,
    ] {
        assert!(is_change(&kind), "{kind:?} must trigger");
    }
}

#[test]
fn event_for_unrelated_sibling_file_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(&cfg, "version: 1\n").unwrap();
    let sibling = dir.path().join("notes.txt");
    std::fs::write(&sibling, "x").unwrap();
    let (files, _) = watch_set(&cfg);
    assert!(!touches_watched(&[sibling], &files));
    assert!(touches_watched(&[cfg], &files));
    // An event that names no path fails open.
    assert!(touches_watched(&[], &files));
}

#[test]
fn atomic_save_rename_onto_watched_file_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(&cfg, "version: 1\n").unwrap();
    let (files, _) = watch_set(&cfg);
    // The editor writes a temp file and renames it onto the config: the event
    // carries the temp path and the target path.
    let tmp = dir.path().join(".faucet.yaml.swp");
    std::fs::write(&tmp, "version: 1\n").unwrap();
    std::fs::rename(&tmp, &cfg).unwrap();
    assert!(touches_watched(&[tmp, cfg], &files));
}

#[cfg(unix)]
#[test]
fn event_matches_through_a_symlinked_config_dir() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let cfg = real.join("faucet.yaml");
    std::fs::write(&cfg, "version: 1\n").unwrap();
    let (files, _) = watch_set(&cfg);
    assert!(touches_watched(&[link.join("faucet.yaml")], &files));
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
#[test]
fn event_matches_on_case_insensitive_fs() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(&cfg, "version: 1\n").unwrap();
    let (files, _) = watch_set(&cfg);
    assert!(touches_watched(&[dir.path().join("FAUCET.yaml")], &files));
}

#[test]
fn normalised_paths_match_for_a_file_removed_mid_save() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(&cfg, "x").unwrap();
    let before = norm_path(&cfg);
    std::fs::remove_file(&cfg).unwrap();
    assert_eq!(norm_path(&cfg), before);
}

#[test]
fn diff_dirs_reports_adds_and_removes() {
    let old: BTreeSet<PathBuf> = ["/a", "/b"].iter().map(PathBuf::from).collect();
    let new: BTreeSet<PathBuf> = ["/b", "/c"].iter().map(PathBuf::from).collect();
    let (add, remove) = diff_dirs(&old, &new);
    assert_eq!(add, vec![PathBuf::from("/c")]);
    assert_eq!(remove, vec![PathBuf::from("/a")]);
}

#[test]
fn a_failed_one_shot_sample_is_a_failure_exit() {
    assert!(finish_one_shot(&None).is_ok());
    let err = finish_one_shot(&Some("quality check aborted".into())).unwrap_err();
    assert!(matches!(err, CliError::PipelineHadFailures { count: 1 }));
}

/// R-ops L4: the `--sample` fixture and the `.env` beside the config retrigger
/// a rerun; an unrelated sibling still does not.
#[test]
fn the_sample_fixture_and_the_env_file_are_watched() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("faucet.yaml");
    std::fs::write(&cfg, "version: 1\n").unwrap();
    let sample = dir.path().join("in.jsonl");
    std::fs::write(&sample, "{}\n").unwrap();
    let sibling = dir.path().join("notes.txt");
    std::fs::write(&sibling, "x").unwrap();
    let args = DevArgs {
        config: cfg.clone(),
        row: None,
        sample: Some(sample.clone()),
        live: false,
        limit: 10,
        once: false,
        debounce_ms: 300,
        profile: None,
    };
    let extra = data_files(&args);
    assert_eq!(extra, vec![sample.clone(), dir.path().join(".env")]);
    let (files, dirs) = watch_set_with(&cfg, &extra);
    assert!(touches_watched(&[sample], &files), "the sample reruns");
    // The env file is watched before it exists: creating it reruns.
    assert!(touches_watched(&[dir.path().join(".env")], &files));
    assert!(touches_watched(&[cfg], &files));
    assert!(
        !touches_watched(&[sibling], &files),
        "a sibling nobody reads"
    );
    assert_eq!(dirs.len(), 1);
    // Without a sample only the env file is added.
    let live = DevArgs {
        sample: None,
        live: true,
        ..args
    };
    assert_eq!(data_files(&live), vec![dir.path().join(".env")]);
}

/// The watch loop reruns when a watched config is saved: after the first
/// save the previous output is the new run's records, and a save that breaks
/// the config reports the failure and keeps watching.
#[tokio::test]
async fn the_watch_loop_reruns_on_a_saved_config() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("p.yaml");
    let valid = |n: usize| {
        format!(
            "version: 1\n# save {n}\npipeline:\n  source:\n    type: csv\n    config:\n      path: in.csv\n  sink:\n    type: jsonl\n    config:\n      path: out.jsonl\n"
        )
    };
    std::fs::write(&cfg, valid(0)).unwrap();
    let args = DevArgs {
        config: cfg.clone(),
        row: None,
        sample: None,
        live: false,
        limit: 10,
        once: false,
        debounce_ms: 50,
        profile: None,
    };
    let writer_cfg = cfg.clone();
    let writer = tokio::spawn(async move {
        // Editors save more than once; the loop must catch at least one.
        for n in 1..=8 {
            tokio::time::sleep(Duration::from_millis(250)).await;
            std::fs::write(&writer_cfg, valid(n)).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        std::fs::write(&writer_cfg, "version: 1\nnot: [closed\n").unwrap();
    });
    let mut prev: Vec<Value> = Vec::new();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        watch_loop(args, vec![json!({"a": 1})], &mut prev),
    )
    .await;
    writer.abort();
    assert!(
        outcome.is_err(),
        "the loop only ends on Ctrl-C: {outcome:?}"
    );
    assert_eq!(prev, vec![json!({"a": 1})], "the rerun's output is kept");
}
