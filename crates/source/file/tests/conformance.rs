//! `faucet-conformance` battery for the file source: schema validity (1),
//! bounded-memory streaming (2), bookmark round-trip (3), errors-not-panics
//! (6), `batch_size: 0` (9), connector name (10), preflight (11) and the
//! discover round-trip.

use faucet_core::Source;
use faucet_source_file::{FileSource, FileSourceConfig, IncrementalBy};
use std::io::Write;

fn fixture(total: usize) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for part in 0..2 {
        let mut f = std::fs::File::create(dir.path().join(format!("part-{part}.jsonl"))).unwrap();
        for i in 0..total / 2 {
            writeln!(f, "{{\"id\":{},\"part\":{part}}}", i + part * total / 2).unwrap();
        }
    }
    dir
}

fn path(dir: &tempfile::TempDir) -> String {
    dir.path().to_string_lossy().into_owned()
}

#[test]
fn conformance_config_schema_valid() {
    let source = FileSource::new(FileSourceConfig::new("/tmp/x")).unwrap();
    faucet_conformance::assert_config_schema_valid(&source);
}

#[test]
fn conformance_connector_name_nonempty() {
    let source = FileSource::new(FileSourceConfig::new("/tmp/x")).unwrap();
    faucet_conformance::assert_connector_name_nonempty(&source);
    assert_eq!(source.connector_name(), "file");
}

#[tokio::test]
async fn conformance_bounded_memory() {
    let dir = fixture(4_000);
    let source = FileSource::new(FileSourceConfig::new(path(&dir)).with_batch_size(250)).unwrap();
    faucet_conformance::assert_bounded_memory(&source, 250, 4_000).await;
}

#[tokio::test]
async fn conformance_bookmark_roundtrip() {
    let dir = fixture(10);
    let source =
        FileSource::new(FileSourceConfig::new(path(&dir)).incremental(IncrementalBy::Name))
            .unwrap();
    let expected = faucet_core::json!({"id": 10});
    let next = dir.path().join("zz-tail.jsonl");
    faucet_conformance::assert_bookmark_resume_records_after(
        &source,
        std::slice::from_ref(&expected),
        || async {
            std::fs::write(next, format!("{expected}\n")).unwrap();
        },
    )
    .await;
}

#[tokio::test]
async fn conformance_batch_size_zero_single_page() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("one.jsonl"), "{\"a\":1}\n{\"a\":2}\n").unwrap();
    let source = FileSource::new(FileSourceConfig::new(path(&dir)).with_batch_size(0)).unwrap();
    faucet_conformance::assert_batch_size_zero_single_page(&source).await;
}

#[tokio::test]
async fn conformance_preflight_check_wellformed() {
    let dir = fixture(4);
    let source = FileSource::new(FileSourceConfig::new(path(&dir))).unwrap();
    faucet_conformance::assert_preflight_check_wellformed(
        &source,
        &faucet_core::check::CheckContext::default(),
    )
    .await;
}

#[tokio::test]
async fn conformance_errors_not_panics() {
    let source =
        FileSource::new(FileSourceConfig::new("/nonexistent/faucet-conformance/in")).unwrap();
    faucet_conformance::assert_errors_not_panics(&source).await;
}

#[tokio::test]
async fn conformance_discover_roundtrips() {
    let dir = fixture(4);
    let base = serde_json::to_value(FileSourceConfig::new(path(&dir))).unwrap();
    let source = FileSource::new(FileSourceConfig::new(path(&dir))).unwrap();
    faucet_conformance::assert_discover_roundtrips(&source, |patch| {
        let cfg = faucet_conformance::merge_config_patch(base.clone(), &patch);
        async move {
            let cfg: FileSourceConfig = serde_json::from_value(cfg).unwrap();
            Box::new(FileSource::new(cfg).unwrap()) as Box<dyn Source>
        }
    })
    .await;
}

// ── Descriptor (RFC 0013): agrees with the built source ─────────────────────

#[test]
fn descriptor_matches_built_source() {
    for v in [
        serde_json::json!({"path": "/tmp/x"}),
        serde_json::json!({"path": "https://example.test/a.csv"}),
        serde_json::json!({"path": "/tmp/x", "format": "parquet"}),
        serde_json::json!({"path": "/tmp/x", "format": "avro"}),
        serde_json::json!({"path": "/tmp/x", "format": "csv"}),
    ] {
        let cfg: FileSourceConfig = serde_json::from_value(v.clone()).unwrap();
        let built = FileSource::new(cfg).expect("source builds");
        faucet_conformance::assert_descriptor_matches_source(
            &faucet_source_file::DESCRIPTOR,
            "file",
            &v,
            &built,
        );
    }
}

// ── Check: backend calls honour the call deadline and cancel (#880) ──────────

/// An `http(s)://` path: the fetch is the backend call.
#[tokio::test]
async fn conformance_call_deadline() {
    let hung = faucet_conformance::hung::SilentListener::start()
        .await
        .expect("listener");
    let url = format!("{}/data.jsonl", hung.http_url());
    faucet_conformance::calls::assert_source_call_deadline(|| {
        FileSource::new(FileSourceConfig::new(url.clone())).unwrap()
    })
    .await;
}

/// The response headers arrive, then the body stops mid-stream: the read must
/// still end at the deadline and on cancel, because the body is read under the
/// call context too (#880), not only the request.
#[tokio::test]
async fn conformance_call_deadline_bounds_a_stalled_body() {
    use faucet_conformance::hung::{Reply, StallingBodyServer};
    let server = StallingBodyServer::start(|method, _target| {
        if method == "HEAD" {
            Reply::full("application/x-ndjson", "")
        } else {
            Reply::stall_body("application/x-ndjson", "{\"id\":1}\n", 4096)
        }
    })
    .await
    .expect("server");
    let url = format!("{}/data.jsonl", server.http_url());
    faucet_conformance::calls::assert_source_call_deadline(|| {
        FileSource::new(FileSourceConfig::new(url.clone())).unwrap()
    })
    .await;
}

/// Check 22: the first page arrives before the body is exhausted. A local
/// file's reads cannot be counted from outside the source, so the JSON Lines
/// body is served over HTTP by a server that counts each line the socket
/// accepted — the same line decoder reads both. 200k lines (~20 MB) outrun
/// every socket buffer on the way.
#[tokio::test(flavor = "multi_thread")]
async fn conformance_first_page_before_exhaustion() {
    let total = 200_000;
    let batch = 500;
    let server = faucet_conformance::counting::CountingLinesServer::start(
        "events.jsonl",
        "application/x-ndjson",
        total,
        |i| format!("{{\"id\":{i},\"pad\":\"{}\"}}", "x".repeat(80)),
    )
    .await
    .expect("counting server");
    let source =
        FileSource::new(FileSourceConfig::new(server.url()).with_batch_size(batch)).unwrap();
    faucet_conformance::assert_first_page_before_exhaustion(&source, batch, total, || {
        server.served()
    })
    .await;
    // The server tallies a line after its write returns, which can trail the reader.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while server.served() < total {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the counter saw every line");
    assert_eq!(server.served(), total, "the counter saw every line");
}
