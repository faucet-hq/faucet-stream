//! Integration tests for the SFTP source against a real SSH server.
//!
//! The crate had none: everything under `stream.rs` — the directory listing,
//! the per-format decode, and (since #619) the bounded-concurrency prefetch —
//! was unexercised, which is a poor place to be for a *concurrent* reader
//! sharing one SSH channel. `russh-sftp` multiplexes requests over that
//! channel, so whether N reads in flight actually work is a property of the
//! library and the server, not something a unit test can assert.
//!
//! Requires Docker. Files are copied into the image rather than uploaded, so
//! the test depends on nothing but the server itself.

#![cfg(not(target_os = "windows"))]

use std::collections::HashMap;

use faucet_common_sftp::SftpConnectionConfig;
use faucet_core::Source;
use faucet_source_sftp::{SftpFormat, SftpSource, SftpSourceConfig};
use futures::StreamExt;
use serde_json::Value;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const USER: &str = "faucet";
const PASS: &str = "secret";

/// `atmoz/sftp` takes `user:pass:::dir` and chroots the account to its home, so
/// the remote path the connector sees is `/data`.
///
/// Files are baked in with `with_copy_to`: the image creates the directory
/// itself, and copying avoids needing a working *upload* path to test the
/// *download* one.
async fn start_sftp_inner(
    files: &[(String, String)],
    sshd_config: Option<&'static str>,
) -> Option<(ContainerAsync<GenericImage>, u16)> {
    let container = faucet_conformance::containers::start_or_skip(
        || {
            let mut image = GenericImage::new(
                "atmoz/sftp",
                "alpine@sha256:43dd1c023cf1bae487127d4b54660b0aee6e94c188a6599be36fb89ba115f961",
            )
            .with_exposed_port(22.tcp())
            .with_wait_for(WaitFor::message_on_stderr("Server listening on"))
            .with_cmd(vec![format!("{USER}:{PASS}:::data")]);
            for (name, body) in files {
                image = image.with_copy_to(
                    format!("/home/{USER}/data/{name}"),
                    body.clone().into_bytes(),
                );
            }
            if let Some(config) = sshd_config {
                image = image.with_copy_to("/etc/ssh/sshd_config", config.as_bytes().to_vec());
            }
            image
        },
        &Default::default(),
    )
    .await?;
    let port = container.get_host_port_ipv4(22).await.ok()?;
    Some((container, port))
}

fn source(port: u16, format: SftpFormat, concurrency: usize, batch: usize) -> SftpSource {
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    SftpSource::new(
        SftpSourceConfig::new(conn, "/data")
            .format(format)
            .with_batch_size(batch)
            .concurrency(concurrency),
    )
    .expect("config is valid")
}

async fn drain(src: &SftpSource, batch: usize) -> Vec<Value> {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, batch);
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        out.extend(page.expect("page reads").records);
    }
    out
}

/// `n` single-record JSONL files, zero-padded so lexicographic listing order is
/// numeric order.
fn jsonl_files(n: i64) -> Vec<(String, String)> {
    (1..=n)
        .map(|i| (format!("part-{i:04}.jsonl"), format!("{{\"id\":{i}}}\n")))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_reads_return_every_file_once_in_listing_order() {
    // The #619 property, and the one a shared SSH channel could plausibly
    // break: with `concurrency` reads in flight, every file must still appear
    // exactly once and in listing order.
    let Some((_c, port)) = start_sftp(&jsonl_files(12)).await else {
        return;
    };

    let ids: Vec<i64> = drain(&source(port, SftpFormat::Jsonl, 4, 1_000), 1_000)
        .await
        .iter()
        .map(|r| r["id"].as_i64().expect("id"))
        .collect();

    assert_eq!(
        ids,
        (1..=12).collect::<Vec<i64>>(),
        "a concurrent read must not drop, duplicate, or reorder files"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_serial_read_and_a_concurrent_read_agree() {
    // Concurrency must be invisible in the output. Comparing the two directly
    // is a stronger statement than checking either alone.
    let Some((_c, port)) = start_sftp(&jsonl_files(8)).await else {
        return;
    };

    let serial = drain(&source(port, SftpFormat::Jsonl, 1, 1_000), 1_000).await;
    let concurrent = drain(&source(port, SftpFormat::Jsonl, 8, 1_000), 1_000).await;
    assert_eq!(serial.len(), 8);
    assert_eq!(serial, concurrent);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrency_zero_reads_serially_rather_than_stalling() {
    // A `buffered(0)` stream yields nothing forever, so `0` has to be clamped.
    let Some((_c, port)) = start_sftp(&jsonl_files(3)).await else {
        return;
    };

    let records = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        drain(&source(port, SftpFormat::Jsonl, 0, 1_000), 1_000),
    )
    .await
    .expect("concurrency = 0 must read serially, not hang");
    assert_eq!(records.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_text_and_json_array_survive_the_concurrent_path() {
    // The two whole-file formats: unlike JSONL these hold `concurrency` bodies
    // at once, so a prefetch that mixed up which body belonged to which path
    // would show here.
    let files = vec![
        ("a.json".to_string(), "[{\"id\":1},{\"id\":2}]".to_string()),
        ("b.json".to_string(), "[{\"id\":3}]".to_string()),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };

    let arr = drain(&source(port, SftpFormat::JsonArray, 2, 1_000), 1_000).await;
    let ids: Vec<i64> = arr.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3]);

    let raw = drain(&source(port, SftpFormat::RawText, 2, 1_000), 1_000).await;
    assert_eq!(raw.len(), 2, "raw_text emits one record per file");
    let paths: Vec<&str> = raw.iter().map(|r| r["path"].as_str().unwrap()).collect();
    assert!(
        paths[0].ends_with("a.json") && paths[1].ends_with("b.json"),
        "records must carry their own path, in order: {paths:?}"
    );
    assert!(raw[0]["content"].as_str().unwrap().contains("\"id\":1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_glob_filters_the_listing() {
    let files = vec![
        ("keep-1.jsonl".to_string(), "{\"id\":1}\n".to_string()),
        ("skip.txt".to_string(), "not json".to_string()),
        ("keep-2.jsonl".to_string(), "{\"id\":2}\n".to_string()),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };

    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let src = SftpSource::new(
        SftpSourceConfig::new(conn, "/data")
            .glob("*.jsonl")
            .concurrency(4),
    )
    .expect("config is valid");

    let ids: Vec<i64> = drain(&src, 1_000)
        .await
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec![1, 2],
        "the non-matching file must never be opened — decoding it would fail"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_line_is_blamed_on_its_own_file_even_when_prefetched() {
    // With a look-ahead, several files are in flight when one fails; the error
    // must still name the offending file and line.
    let files = vec![
        ("a.jsonl".to_string(), "{\"id\":1}\n".to_string()),
        ("b.jsonl".to_string(), "not json at all\n".to_string()),
        ("c.jsonl".to_string(), "{\"id\":3}\n".to_string()),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };

    let src = source(port, SftpFormat::Jsonl, 4, 1_000);
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1_000);
    let mut err = None;
    while let Some(page) = pages.next().await {
        if let Err(e) = page {
            err = Some(e);
            break;
        }
    }
    let err = err.expect("the malformed file must fail the stream");
    let msg = err.to_string();
    assert!(msg.contains("b.jsonl"), "must name the file: {msg}");
    assert!(msg.contains("line 1"), "must name the line: {msg}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sinks_upload_scratch_is_not_read() {
    // #789 FILE-06: an in-flight or orphaned upload of an SFTP sink sits next
    // to the published file under a scratch name; it is not data.
    let files = vec![
        ("a.jsonl".to_string(), "{\"id\":1}\n".to_string()),
        (
            "a.jsonl.faucet-tmp-upload-0f3e".to_string(),
            "{\"id\":2}\n".to_string(),
        ),
        ("b.jsonl.faucet-tmp".to_string(), "{\"id\":3}\n".to_string()),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };
    let records = drain(&source(port, SftpFormat::Jsonl, 2, 1_000), 1_000).await;
    assert_eq!(records, vec![serde_json::json!({"id": 1})]);
}

/// [`start_sftp_inner`], failing instead of skipping when `FAUCET_REQUIRE_BACKENDS`
/// is set — CI provides Docker, so an unavailable backend is a failure there.
async fn start_sftp(files: &[(String, String)]) -> Option<(ContainerAsync<GenericImage>, u16)> {
    let started = start_sftp_inner(files, None).await;
    if started.is_none() {
        faucet_conformance::containers::backend_missing(
            "start_sftp: the test backend is unavailable",
        );
    }
    started
}

#[tokio::test(flavor = "multi_thread")]
async fn symlinked_files_are_read_and_symlinked_directories_skipped() {
    let files = vec![
        ("a.jsonl".to_string(), "{\"id\":1}\n".to_string()),
        ("sub/inner.jsonl".to_string(), "{\"id\":2}\n".to_string()),
    ];
    let Some((c, port)) = start_sftp(&files).await else {
        return;
    };
    let dir = format!("/home/{USER}/data");
    let mut exec = c
        .exec(testcontainers::core::ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!("ln -s a.jsonl {dir}/link.jsonl && ln -s sub {dir}/dirlink"),
        ]))
        .await
        .expect("symlinks");
    let _ = exec.stdout_to_vec().await;
    let records = drain(&source(port, SftpFormat::Jsonl, 2, 1_000), 1_000).await;
    assert_eq!(
        records,
        vec![serde_json::json!({"id": 1}), serde_json::json!({"id": 1})],
        "the symlinked file is read; the symlinked directory is not"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whole_file_past_max_object_bytes_fails_with_its_name() {
    // `json_array` buffers a whole file; one past the cap must fail with an
    // error naming it rather than be read into memory.
    let big = format!("[{}]", vec!["{\"id\":1}"; 50].join(","));
    let files = vec![
        ("a-small.json".to_string(), "[{\"id\":1}]".to_string()),
        ("b-big.json".to_string(), big),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let mut config = SftpSourceConfig::new(conn, "/data")
        .format(SftpFormat::JsonArray)
        .with_batch_size(1);
    config.max_object_bytes = 64;
    let src = SftpSource::new(config).expect("config is valid");

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1);
    let mut records = 0;
    let mut error = None;
    while let Some(page) = pages.next().await {
        match page {
            Ok(p) => records += p.records.len(),
            Err(e) => {
                error = Some(e.to_string());
                break;
            }
        }
    }
    assert_eq!(records, 1, "the file under the cap is read");
    let error = error.expect("the file over the cap fails");
    assert!(
        error.contains("b-big.json") && error.contains("max_object_bytes"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newline_free_jsonl_file_fails_at_max_object_bytes() {
    // `jsonl` streams line by line; one line is still bounded by
    // `max_object_bytes`, so a file with no newline fails instead of being
    // buffered whole.
    let long = format!("[{}]", vec!["{\"id\":1}"; 50].join(","));
    let files = vec![
        (
            "a-short.jsonl".to_string(),
            "{\"id\":1}\n{\"id\":2}\n".to_string(),
        ),
        ("b-long.jsonl".to_string(), long),
    ];
    let Some((_c, port)) = start_sftp(&files).await else {
        return;
    };
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let mut config = SftpSourceConfig::new(conn, "/data")
        .format(SftpFormat::Jsonl)
        .with_batch_size(1)
        .concurrency(1);
    config.max_object_bytes = 64;
    let src = SftpSource::new(config).expect("config is valid");
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1);
    let mut records = 0;
    let mut error = None;
    while let Some(page) = pages.next().await {
        match page {
            Ok(p) => records += p.records.len(),
            Err(e) => {
                error = Some(e.to_string());
                break;
            }
        }
    }
    assert_eq!(records, 2, "the short-lined file is read");
    let error = error.expect("the newline-free file fails");
    assert!(error.contains("max_object_bytes"), "{error}");
}

/// The image's sshd configuration with one session per connection.
const ONE_SESSION_SSHD_CONFIG: &str = "Protocol 2
HostKey /etc/ssh/ssh_host_ed25519_key
HostKey /etc/ssh/ssh_host_rsa_key
UseDNS no
PermitRootLogin no
X11Forwarding no
AllowTcpForwarding no
Subsystem sftp internal-sftp
ForceCommand internal-sftp
ChrootDirectory %h
MaxSessions 1
";

async fn drain_result(src: &SftpSource) -> Result<Vec<Value>, String> {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 1_000);
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        out.extend(page.map_err(|e| e.to_string())?.records);
    }
    Ok(out)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_directory_over_the_entry_limit_fails_the_listing() {
    let Some((_c, port)) = start_sftp(&jsonl_files(3)).await else {
        return;
    };
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let mut config = SftpSourceConfig::new(conn.clone(), "/data").glob("part-0001.jsonl");
    config.max_listed_entries = 2;
    let error = drain_result(&SftpSource::new(config).expect("config is valid"))
        .await
        .expect_err("three entries are over a limit of two, matching or not");
    assert!(
        error.contains("'/data'") && error.contains("max_listed_entries"),
        "{error}"
    );

    let mut config = SftpSourceConfig::new(conn, "/data");
    config.max_listed_entries = 3;
    let records = drain_result(&SftpSource::new(config).expect("config is valid"))
        .await
        .expect("exactly the limit lists");
    assert_eq!(records.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn listing_then_reading_works_with_one_session_allowed() {
    let Some((_c, port)) = start_sftp_inner(&jsonl_files(4), Some(ONE_SESSION_SSHD_CONFIG)).await
    else {
        faucet_conformance::containers::backend_missing(
            "listing_then_reading_works_with_one_session_allowed: the test backend is unavailable",
        );
        return;
    };
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let handle = faucet_common_sftp::authenticate(&conn)
        .await
        .expect("authenticates");
    let lister = handle.lister().await.expect("the listing channel opens");
    let refused = handle
        .lister()
        .await
        .err()
        .expect("a second channel is refused");
    assert!(
        matches!(
            refused,
            faucet_common_sftp::ListError::ChannelRefused { .. }
        ),
        "{refused}"
    );
    assert!(refused.to_string().contains("MaxSessions"), "{refused}");
    lister.close().await;
    drop(handle);

    let records = drain(&source(port, SftpFormat::Jsonl, 2, 1_000), 1_000).await;
    let ids: Vec<i64> = records
        .iter()
        .map(|r| r["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(
        ids,
        [1, 2, 3, 4],
        "the listing channel closes before the read opens"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_symlinked_file_is_resolved_by_the_listing() {
    let files = vec![("real.jsonl".to_string(), "{\"id\":7}\n".to_string())];
    let Some((c, port)) = start_sftp(&files).await else {
        return;
    };
    let dir = format!("/home/{USER}/data");
    let mut exec = c
        .exec(testcontainers::core::ExecCommand::new([
            "sh".to_string(),
            "-c".to_string(),
            format!("ln -s real.jsonl {dir}/alias.jsonl && ln -s missing {dir}/broken.jsonl"),
        ]))
        .await
        .expect("symlinks");
    let _ = exec.stdout_to_vec().await;
    let conn = SftpConnectionConfig::with_password("127.0.0.1", USER, PASS).port(port);
    let config = SftpSourceConfig::new(conn.clone(), "/data").glob("alias*");
    let records = drain_result(&SftpSource::new(config).expect("config is valid"))
        .await
        .expect("the link is followed");
    assert_eq!(records, vec![serde_json::json!({"id": 7})]);

    // Selected from a directory, a dangling link is skipped like an entry
    // that vanished (FILES-M4); it used to fail every run.
    let config = SftpSourceConfig::new(conn.clone(), "/data").glob("broken*");
    let records = drain_result(&SftpSource::new(config).expect("config is valid"))
        .await
        .expect("a dangling link in a listing is skipped");
    assert!(records.is_empty(), "{records:?}");

    // Named directly, it is still an error.
    let config = SftpSourceConfig::new(conn.clone(), "/data/broken.jsonl");
    let error = drain_result(&SftpSource::new(config).expect("config is valid"))
        .await
        .expect_err("a dangling link cannot be stat'ed");
    assert!(
        error.contains("SFTP stat '/data/broken.jsonl' failed"),
        "{error}"
    );

    let handle = faucet_common_sftp::authenticate(&conn)
        .await
        .expect("authenticates");
    let lister = handle.lister().await.expect("the listing channel opens");
    let target = lister
        .metadata("/data/alias.jsonl")
        .await
        .expect("the link is followed");
    assert!(target.file_type().is_file());
    drop(lister);
    let session = handle.open_session().await.expect("a session opens");
    assert!(session.try_exists("/data/real.jsonl").await.expect("stat"));
    assert!(handle.refusal().is_none());
}
