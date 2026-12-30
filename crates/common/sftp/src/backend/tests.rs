use super::*;

#[tokio::test]
async fn the_backend_is_lazy_and_probes_by_connecting() {
    use faucet_common_file::write::{Area, StorageBackend};
    let template = NameTemplate::from_path(
        "x.jsonl",
        faucet_core::FileFormat::JsonLines,
        faucet_core::Compression::None,
        false,
    )
    .unwrap()
    .1;
    let mut conn = SftpConnectionConfig::with_password("127.0.0.1", "u", "p");
    conn.port = 1;
    let backend = SftpBackend::builder(conn)
        .concurrency(2)
        .scratch_dir(None)
        .build("/out/", &template)
        .unwrap();
    assert_eq!(
        backend.describe(Area::Destination, "x.jsonl"),
        "sftp://127.0.0.1:1/out/x.jsonl"
    );
    assert_eq!(backend.connection().port, 1);
    assert_eq!(backend.remote().upload_concurrency(), 2);
    assert!(format!("{backend:?}").contains("SftpBackend"));
    backend.set_call_context(faucet_core::CallContext::new());
    backend.set_roundtrip_recorder(Arc::new(RoundtripRecorder::new(
        faucet_core::observability::RoundtripSide::Sink,
        "p",
        "r",
        "sftp",
    )));
    let report = backend
        .check(&CheckContext {
            timeout: std::time::Duration::from_secs(3),
        })
        .await
        .unwrap()
        .expect("a probe");
    assert_eq!(report.failed_count(), 1, "{report:?}");
}

#[test]
fn prefixes_split_into_directory_and_name_start() {
    assert_eq!(split_prefix("/out/"), ("/out".to_string(), ""));
    assert_eq!(split_prefix("/out/run-"), ("/out".to_string(), "run-"));
    assert_eq!(split_prefix("/x"), ("/".to_string(), "x"));
    assert_eq!(split_prefix("rel"), (".".to_string(), "rel"));
    assert_eq!(parent("/a/b/c"), Some("/a/b"));
    assert_eq!(parent("c"), None);
    assert_eq!(ancestors("/a/b"), ["/a", "/a/b"]);
    assert_eq!(ancestors("a/b"), ["a", "a/b"]);
    assert_eq!(ancestors("/"), Vec::<String>::new());
    let o = SftpObjects::new(SftpConnectionConfig::with_password("h", "u", "p"));
    assert_eq!(o.describe("/out/a.jsonl"), "sftp://h:22/out/a.jsonl");
}

#[test]
fn upload_scratch_stays_beside_the_output_and_is_hidden_from_legacy_readers() {
    use faucet_common_file::write::{is_scratch_name, upload_scratch_key};
    let id = uuid::Uuid::from_u128(1);
    let scratch = ".faucet-tmp-upload-sftp-00000000000000000000000000000001";
    for (key, expected) in [
        ("fixed.jsonl", scratch.to_string()),
        ("/fixed.jsonl", format!("/{scratch}")),
        ("nested/part-00001.jsonl", format!("nested/{scratch}")),
        (
            "/out/.faucet-overwrite-run/part-00001.jsonl",
            format!("/out/.faucet-overwrite-run/{scratch}"),
        ),
        (
            "/out/.faucet-overwrite-run.commits/last",
            format!("/out/.faucet-overwrite-run.commits/{scratch}"),
        ),
    ] {
        assert_eq!(upload_scratch(key, id), expected);
    }
    assert!(is_scratch_name(scratch));
    assert!(is_scratch_name(&upload_scratch_key("fixed.jsonl", "old")));
    for name in ["fixed.jsonl", "part-{part}.jsonl", "{part}"] {
        let template = NameTemplate { name: name.into() };
        assert!(template.owns_scratch(&upload_scratch_key(&template.file_name(1), "old")));
        assert!(!template.owns_scratch(scratch), "{name}");
        assert!(template.part_of(scratch).is_none(), "{name}");
    }
}

#[test]
fn sftp_builder_refuses_reserved_fixed_and_numbered_outputs() {
    for name in [
        ".faucet-tmp-upload-sftp-fixed.jsonl",
        ".faucet-tmp-upload-sftp-{part}.jsonl",
    ] {
        let template = NameTemplate { name: name.into() };
        let cfg = SftpConnectionConfig::with_password("127.0.0.1", "u", "p");
        assert!(matches!(
            SftpBackend::builder(cfg).build("/out/", &template),
            Err(FaucetError::Config(message)) if message.contains("reserved for uploads")
        ));
    }
}

fn status(code: crate::StatusCode) -> SftpError {
    SftpError::Status(russh_sftp::protocol::Status {
        id: 1,
        status_code: code,
        error_message: "m".into(),
        language_tag: "en".into(),
    })
}

#[test]
fn only_a_failure_below_the_protocol_marks_the_session_dead() {
    type Probe = Result<Result<String, SftpError>, tokio::time::error::Elapsed>;
    let alive: Probe = Ok(Ok("/".into()));
    assert!(!session_is_dead(&alive));
    let refused: Probe = Ok(Err(status(crate::StatusCode::PermissionDenied)));
    assert!(!session_is_dead(&refused));
    for e in [
        SftpError::IO("channel closed".into()),
        SftpError::Timeout,
        SftpError::UnexpectedBehavior("RecvError".into()),
    ] {
        let p: Probe = Ok(Err(e));
        assert!(session_is_dead(&p));
    }
}

#[tokio::test]
async fn a_failed_operation_without_a_session_stays_an_error() {
    let objects = SftpObjects::new(SftpConnectionConfig::with_password("127.0.0.1", "u", "p"));
    let r: Result<(), FaucetError> = objects
        .guarded(async { Err(FaucetError::Sink("boom".into())) })
        .await;
    assert!(r.unwrap_err().to_string().contains("boom"));
    assert!(objects.session.lock().await.is_none());
}

#[test]
fn only_no_such_file_means_missing() {
    use crate::StatusCode;
    assert!(!missing("stat", "/p", status(StatusCode::NoSuchFile)).unwrap());
    let e = missing("stat", "/p", status(StatusCode::PermissionDenied))
        .unwrap_err()
        .to_string();
    assert!(e.contains("SFTP stat '/p' failed"), "{e}");
    assert!(missing("stat", "/p", status(StatusCode::Failure)).is_err());
    assert!(missing("stat", "/p", SftpError::Timeout).is_err());
}

async fn server() -> Option<(
    testcontainers::ContainerAsync<testcontainers::GenericImage>,
    u16,
)> {
    use testcontainers::ImageExt;
    use testcontainers::core::{IntoContainerPort, WaitFor};
    let c = faucet_conformance::containers::start_or_skip(
        || {
            testcontainers::GenericImage::new("atmoz/sftp", "alpine")
                .with_exposed_port(22.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server listening on"))
                .with_cmd(vec!["faucet:secret:::data".to_string()])
        },
        &Default::default(),
    )
    .await?;
    let port = c.get_host_port_ipv4(22).await.expect("port");
    Some((c, port))
}

/// C3 (#783): a stat the server refuses (here: a directory the user cannot
/// traverse) is an error, not "missing" — a listing that silently came
/// back empty let an overwrite commit promote nothing and prune the
/// destination, and a delete that silently did nothing left files behind.
#[tokio::test(flavor = "multi_thread")]
async fn refused_stats_are_errors_not_missing_files() {
    let Some((_c, port)) = server().await else {
        return;
    };
    let cfg = SftpConnectionConfig::with_password("127.0.0.1", "faucet", "secret").port(port);
    let o = SftpObjects::new(cfg);
    let conn = o.connection().await.unwrap();
    let sftp = conn.session();
    sftp.create_dir("/data/locked").await.unwrap();
    sftp.create_dir("/data/locked/sub").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("f");
    std::fs::write(&src, b"x\n").unwrap();
    o.upload(&src, "/data/locked/sub/f").await.unwrap();
    assert_eq!(
        o.list("/data/locked/sub/").await.unwrap(),
        ["/data/locked/sub/f"]
    );
    assert!(o.list("/data/nope/").await.unwrap().is_empty());
    o.delete("/data/nope/f").await.unwrap();

    let mut attrs = russh_sftp::protocol::FileAttributes::empty();
    attrs.permissions = Some(0o040000);
    sftp.set_metadata("/data/locked", attrs).await.unwrap();

    let e = o.list("/data/locked/sub/").await.unwrap_err().to_string();
    assert!(e.contains("SFTP list '/data/locked/sub' failed"), "{e}");
    let e = o
        .delete("/data/locked/sub/f")
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("SFTP delete '/data/locked/sub/f' failed"), "{e}");
    assert!(o.exists("/data/locked/sub/f").await.is_err());
    let e = o
        .upload(&src, "/data/locked/sub/new/g")
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("/data/locked/sub"), "{e}");

    let mut attrs = russh_sftp::protocol::FileAttributes::empty();
    attrs.permissions = Some(0o040755);
    sftp.set_metadata("/data/locked", attrs).await.unwrap();
    o.upload(&src, "/data/locked/sub/f").await.unwrap();
    o.rename("/data/locked/sub/f", "/data/moved/deep/f")
        .await
        .unwrap();
    assert!(o.exists("/data/moved/deep/f").await.unwrap());
    assert!(!o.exists("/data/locked/sub/f").await.unwrap());
    std::fs::write(&src, b"y\n").unwrap();
    o.upload(&src, "/data/moved/deep/g").await.unwrap();
    o.rename("/data/moved/deep/g", "/data/moved/deep/f")
        .await
        .unwrap();
    let out = dir.path().join("out");
    o.download("/data/moved/deep/f", &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"y\n");
    assert!(conn.supports_posix_rename());
}

#[tokio::test(flavor = "multi_thread")]
async fn standard_rename_publishes_new_names_and_preserves_existing_destinations() {
    let Some((_c, mut plain)) = live_objects().await else {
        return;
    };
    plain.posix_rename = false;
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let out = dir.path().join("out");
    let live = "/data/standard/live";
    let staged = "/data/standard/staged";

    std::fs::write(&src, b"old\n").unwrap();
    plain.upload(&src, live).await.unwrap();
    std::fs::write(&src, b"new\n").unwrap();
    // Plain RENAME refuses an existing target, so the old file is moved aside,
    // the new one renamed into place and the aside deleted: the replacement
    // works and leaves nothing behind.
    plain.upload(&src, live).await.unwrap();
    plain.download(live, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"new\n");
    assert_eq!(plain.list("/data/standard/").await.unwrap(), [live]);

    std::fs::write(&src, b"newer\n").unwrap();
    plain.upload(&src, staged).await.unwrap();
    plain.rename(staged, live).await.unwrap();
    plain.download(live, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"newer\n");
    assert!(!plain.exists(staged).await.unwrap());
    assert_eq!(plain.list("/data/standard/").await.unwrap(), [live]);

    // A copy an earlier crash left aside does not block the next replacement.
    std::fs::write(&src, b"stale\n").unwrap();
    plain
        .upload(&src, &format!("{live}.faucet-replaced"))
        .await
        .unwrap();
    std::fs::write(&src, b"latest\n").unwrap();
    plain.upload(&src, staged).await.unwrap();
    plain.rename(staged, live).await.unwrap();
    plain.download(live, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"latest\n");
    assert_eq!(plain.list("/data/standard/").await.unwrap(), [live]);

    // A crash between moving the old file aside and renaming the new one in
    // leaves only the aside; the next write to the path cleans it up.
    plain.delete(live).await.unwrap();
    std::fs::write(&src, b"orphan\n").unwrap();
    plain
        .upload(&src, &format!("{live}.faucet-replaced"))
        .await
        .unwrap();
    std::fs::write(&src, b"final\n").unwrap();
    plain.upload(&src, staged).await.unwrap();
    plain.rename(staged, live).await.unwrap();
    plain.download(live, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"final\n");
    assert_eq!(plain.list("/data/standard/").await.unwrap(), [live]);

    plain.upload(&src, staged).await.unwrap();
    let new_name = "/data/standard/new";
    plain.rename(staged, new_name).await.unwrap();
    assert!(!plain.exists(staged).await.unwrap());
    plain.download(new_name, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"final\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn numbered_publication_preserves_peer_and_legacy_upload_scratch() {
    use faucet_common_file::write::{Area, StorageBackend, upload_scratch_key};

    let Some((_container, first)) = live_objects().await else {
        return;
    };
    let template = NameTemplate {
        name: "part-{part}.jsonl".into(),
    };
    for concurrency in [1, 2] {
        let base = format!("/data/concurrency-{concurrency}/");
        let first_key = format!("{base}part-00001.jsonl");
        let second_key = format!("{base}part-00002.jsonl");
        let first_scratch = upload_scratch(&first_key, uuid::Uuid::new_v4());
        let legacy = upload_scratch_key(&first_key, "legacy");
        assert!(first.create_new(&legacy, b"legacy").await.unwrap());

        let conn = first.connection().await.unwrap();
        let mut pending = conn
            .session()
            .open_with_flags(
                first_scratch.as_str(),
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
            .unwrap();
        pending.write_all(b"first").await.unwrap();
        pending.flush().await.unwrap();

        let second = SftpBackend::builder(first.connection.clone())
            .concurrency(concurrency)
            .build(&base, &template)
            .unwrap();
        let local = second.scratch_path(Area::Destination, "part-00002.jsonl");
        std::fs::write(&local, b"second").unwrap();
        second
            .publish(&local, Area::Destination, "part-00002.jsonl")
            .await
            .unwrap();
        second.settle().await.unwrap();
        assert!(first.exists(&first_scratch).await.unwrap());
        assert!(first.exists(&legacy).await.unwrap());

        pending.shutdown().await.unwrap();
        first.rename(&first_scratch, &first_key).await.unwrap();
        let readback = tempfile::tempdir().unwrap();
        let path = readback.path().join("result");
        for (key, expected) in [
            (first_key, b"first".as_slice()),
            (second_key, b"second".as_slice()),
            (legacy, b"legacy".as_slice()),
        ] {
            first.download(&key, &path).await.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), expected);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exclusive_open_refusal_preserves_unowned_scratch() {
    let Some((_container, objects)) = live_objects().await else {
        return;
    };
    let id = uuid::Uuid::new_v4();
    let key = "/data/owned/part-00001.jsonl";
    let scratch = upload_scratch(key, id);
    assert!(objects.create_new(&scratch, b"peer").await.unwrap());

    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("new");
    std::fs::write(&src, b"new").unwrap();
    let error = objects.upload_now(&src, key, id).await.unwrap_err();
    assert!(error.to_string().contains("open for write"), "{error}");
    assert!(!objects.exists(key).await.unwrap());
    let readback = dir.path().join("readback");
    objects.download(&scratch, &readback).await.unwrap();
    assert_eq!(std::fs::read(&readback).unwrap(), b"peer");

    objects.upload(&src, key).await.unwrap();
    objects.download(key, &readback).await.unwrap();
    assert_eq!(std::fs::read(&readback).unwrap(), b"new");
    objects.download(&scratch, &readback).await.unwrap();
    assert_eq!(std::fs::read(&readback).unwrap(), b"peer");
}

const OVERSIZED: u32 = crate::MAX_INBOUND_PACKET + 1;

async fn live_objects() -> Option<(
    testcontainers::ContainerAsync<testcontainers::GenericImage>,
    SftpObjects,
)> {
    let (c, port) = crate::test_support::server().await?;
    Some((c, SftpObjects::new(crate::test_support::config(port))))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_listing_channel_does_not_relabel_later_errors() {
    let Some((_c, o)) = live_objects().await else {
        return;
    };
    let conn = o.connection().await.unwrap();
    assert!(conn.raw.is_some());
    let r: Result<(), FaucetError> = o
        .guarded(async {
            conn.raw_guard.record(OVERSIZED);
            Err(FaucetError::Sink(
                "SFTP list '/data' failed: its own error".into(),
            ))
        })
        .await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains("its own error"), "{e}");
    assert!(
        o.session.lock().await.is_none(),
        "the connection is dropped"
    );

    let dir = tempfile::tempdir().unwrap();
    let e = o
        .download("/data/missing", &dir.path().join("x"))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("SFTP open '/data/missing' failed"), "{e}");
    assert!(!e.contains("packet"), "{e}");

    let fresh = o.connection().await.unwrap();
    fresh.handle.guard.record(OVERSIZED);
    let r: Result<(), FaucetError> = o
        .guarded(async { Err(FaucetError::Sink("a later error".into())) })
        .await;
    let e = r.unwrap_err().to_string();
    assert!(
        e.contains("a later error"),
        "a refusal before the operation: {e}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_listing_channel_is_not_reused() {
    let Some((_c, o)) = live_objects().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("f");
    std::fs::write(&src, b"x\n").unwrap();
    o.upload(&src, "/data/l/a").await.unwrap();
    let old = o.connection().await.unwrap();
    old.raw_guard.record(OVERSIZED);

    let listed = old.list_dir("/data/l", 10, |_, _| true).await.unwrap();
    assert_eq!(listed.len(), 1, "the listing skips the refused channel");
    assert!(
        old.supports_posix_rename(),
        "never downgraded to plain RENAME"
    );
    let e = old
        .posix_rename("/data/l/a", "/data/l/b")
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("packet"), "{e}");

    assert_eq!(o.list("/data/l/").await.unwrap(), ["/data/l/a"]);
    let now = o.connection().await.unwrap();
    assert!(!Arc::ptr_eq(&old, &now), "a new connection");
    assert_eq!(now.refusals(), (0, 0));
    o.rename("/data/l/a", "/data/l/b").await.unwrap();
    assert!(o.exists("/data/l/b").await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_main_channel_reconnects_on_the_next_operation() {
    let Some((_c, o)) = live_objects().await else {
        return;
    };
    let old = o.connection().await.unwrap();
    let r: Result<(), FaucetError> = o
        .guarded(async {
            old.handle.guard.record(OVERSIZED);
            Err(FaucetError::Sink("channel closed".into()))
        })
        .await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains(&OVERSIZED.to_string()), "{e}");
    assert!(o.session.lock().await.is_none());
    assert!(o.exists("/data").await.unwrap());
    let now = o.connection().await.unwrap();
    assert!(!Arc::ptr_eq(&old, &now));

    old.handle.guard.record(OVERSIZED);
    *o.session.lock().await = Some(old.clone());
    assert!(o.exists("/data").await.unwrap());
    assert!(!Arc::ptr_eq(&old, &o.connection().await.unwrap()));
}

/// A create-only-when-absent on a live server: the second create of one key
/// reports "exists" and leaves the first body.
#[tokio::test(flavor = "multi_thread")]
async fn create_new_creates_only_when_absent() {
    let Some((_c, o)) = live_objects().await else {
        return;
    };
    assert!(o.supports_create_new());
    let key = "/data/side/.faucet-overwrite-x.commits/lock-1";
    assert!(o.create_new(key, b"first").await.unwrap());
    assert!(!o.create_new(key, b"second").await.unwrap());
    let dir = tempfile::tempdir().unwrap();
    let to = dir.path().join("got");
    o.download(key, &to).await.unwrap();
    assert_eq!(std::fs::read(&to).unwrap(), b"first");
}
