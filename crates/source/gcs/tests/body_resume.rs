//! An object body that drops mid-stream is resumed from the last byte
//! received, pinned to the generation the read started on, a bounded number
//! of times (`body_resume_attempts`), and each resume is counted.
//!
//! The backend is an in-process HTTP server that announces a full body and
//! closes the connection part-way through it, which is what a dropped
//! transfer looks like to the client. No Docker.
#![allow(clippy::disallowed_methods)] // tests drive raw sockets directly
#![cfg(not(target_os = "windows"))]

use faucet_core::Source;
use faucet_core::observability::{RoundtripRecorder, RoundtripSide};
use faucet_source_gcs::{GcsCredentials, GcsSource, GcsSourceConfig};
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const GENERATION: &str = "7";
const COLLECTION: &str = "/storage/v1/b/b/o";

#[derive(Debug, Clone)]
struct Seen {
    target: String,
    range: Option<(usize, usize)>,
}

/// Serves one object. A media read answers `200` (or `206` for a `Range`)
/// announcing every byte asked for; while `cuts` remain it sends only `keep`
/// of them and closes the connection. A metadata read answers the object's
/// JSON resource.
struct CuttingServer {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: tokio::task::JoinHandle<()>,
}

impl CuttingServer {
    async fn start(body: Vec<u8>, cuts: usize, keep: usize) -> Self {
        Self::start_with_checksum(body, cuts, keep, None).await
    }

    async fn start_with_checksum(
        body: Vec<u8>,
        cuts: usize,
        keep: usize,
        crc32c: Option<&'static str>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new((body, Mutex::new(cuts), keep, seen.clone(), crc32c));
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, state.clone()));
            }
        });
        Self { url, seen, task }
    }

    fn media_reads(&self) -> Vec<Seen> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.target.contains("alt=media"))
            .cloned()
            .collect()
    }
}

impl Drop for CuttingServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type State = Arc<(
    Vec<u8>,
    Mutex<usize>,
    usize,
    Arc<Mutex<Vec<Seen>>>,
    Option<&'static str>,
)>;

async fn serve(mut socket: TcpStream, state: State) {
    let (body, cuts, keep, seen, crc32c) = &*state;
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        match socket.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let target = head
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_string();
    let range = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if !name.eq_ignore_ascii_case("range") {
            return None;
        }
        let (start, end) = value.trim().strip_prefix("bytes=")?.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    });
    seen.lock().unwrap().push(Seen {
        target: target.clone(),
        range,
    });

    if !target.contains("alt=media") {
        let json = if target.split('?').next() == Some(COLLECTION) {
            let size = body.len().to_string();
            serde_json::json!({
                "items": [
                    {"name": "data/_SUCCESS", "size": "0"},
                    {"name": "data/a.jsonl", "size": size},
                    {"name": "data/b.jsonl", "size": size}
                ]
            })
            .to_string()
        } else {
            format!(
                "{{\"name\":\"o\",\"bucket\":\"b\",\"size\":\"{}\",\"generation\":\"{GENERATION}\"}}",
                body.len()
            )
        };
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n{json}",
            json.len()
        );
        let _ = socket.write_all(response.as_bytes()).await;
        let _ = socket.shutdown().await;
        return;
    }

    let (start, end) = range.unwrap_or((0, body.len() - 1));
    let wanted = &body[start..=end];
    let status = match range {
        Some(_) => format!(
            "206 Partial Content\r\ncontent-range: bytes {start}-{end}/{}",
            body.len()
        ),
        None => "200 OK".to_string(),
    };
    let checksum_header = crc32c.map_or_else(String::new, |hash| {
        format!("x-goog-hash: crc32c={hash}\r\n")
    });
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/octet-stream\r\n\
         content-length: {}\r\nx-goog-generation: {GENERATION}\r\n\
         x-goog-metageneration: 1\r\nx-goog-stored-content-length: {}\r\n\
         x-goog-storage-class: STANDARD\r\n{checksum_header}connection: close\r\n\r\n",
        wanted.len(),
        body.len()
    );
    let cut = {
        let mut left = cuts.lock().unwrap();
        let cut = *left > 0 && wanted.len() > *keep;
        if cut {
            *left -= 1;
        }
        cut
    };
    let sent = if cut { &wanted[..*keep] } else { wanted };
    let _ = socket.write_all(response.as_bytes()).await;
    let _ = socket.write_all(sent).await;
    let _ = socket.shutdown().await;
}

fn jsonl(n: i64) -> Vec<u8> {
    (0..n)
        .map(|i| format!("{{\"id\":{i},\"pad\":\"{}\"}}\n", "x".repeat(40)))
        .collect::<String>()
        .into_bytes()
}

async fn source(server: &CuttingServer, attempts: Option<u32>) -> GcsSource {
    let mut config = GcsSourceConfig::new("b")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&server.url)
        .object_keys(vec!["a.jsonl".into()])
        .with_batch_size(50);
    if let Some(attempts) = attempts {
        config = config.body_resume_attempts(attempts);
    }
    GcsSource::new(config).await.expect("source builds offline")
}

fn metered(source: &GcsSource) -> Arc<faucet_core::UsageMeter> {
    let meter = Arc::new(faucet_core::UsageMeter::new());
    source.set_roundtrip_recorder(Arc::new(
        RoundtripRecorder::new(RoundtripSide::Source, "p", "r", "gcs").with_meter(meter.clone()),
    ));
    meter
}

async fn read_all(source: &GcsSource) -> Result<Vec<serde_json::Value>, faucet_core::FaucetError> {
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 50);
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        out.extend(page?.records);
    }
    Ok(out)
}

const SHORT_JSON_LINES: &[u8] = b"{\"id\":0}\n\n{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}";
const SHORT_JSON_LINES_CRC32C: &str = "F+7uNQ==";

async fn capped_json_lines_source(
    server: &CuttingServer,
    key: &str,
    cap: u64,
    verify_checksum: bool,
) -> GcsSource {
    let mut config = GcsSourceConfig::new("b")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&server.url)
        .object_keys(vec![key.into()])
        .with_batch_size(1)
        .verify_length(true)
        .verify_checksum(verify_checksum);
    config.max_object_bytes = cap;
    GcsSource::new(config).await.unwrap()
}

async fn assert_short_json_lines_read(source: &GcsSource) {
    let expected: Vec<_> = (0..5).map(|id| serde_json::json!({"id": id})).collect();
    assert_eq!(source.fetch_all().await.unwrap(), expected);
    assert_eq!(read_all(source).await.unwrap(), expected);
}

async fn assert_json_lines_read_fails_before_rows(source: &GcsSource, reason: &str) {
    let buffered = source.fetch_all().await.unwrap_err();
    let ctx = HashMap::new();
    let streamed = source
        .stream_pages(&ctx, 1)
        .next()
        .await
        .expect("a read result")
        .unwrap_err();
    for err in [buffered, streamed] {
        let faucet_core::FaucetError::Source(message) = err else {
            panic!("expected a source error, got {err}");
        };
        assert!(
            message.contains("a.jsonl") && message.contains(reason),
            "{message}"
        );
    }
}

#[test]
fn buffered_gcs_json_lines_caps_each_line() {
    faucet_conformance::block_on_large_stack(async {
        let server = CuttingServer::start(SHORT_JSON_LINES.to_vec(), 0, 0).await;
        let source = capped_json_lines_source(&server, "a.jsonl", 24, false).await;
        assert_short_json_lines_read(&source).await;
    });
}

#[cfg(feature = "compression")]
#[test]
fn buffered_gcs_json_lines_caps_each_decompressed_line() {
    faucet_conformance::block_on_large_stack(async {
        let body =
            faucet_core::compress_buf(SHORT_JSON_LINES, faucet_core::Compression::Gzip).unwrap();
        let server = CuttingServer::start(body, 0, 0).await;
        let source = capped_json_lines_source(&server, "a.jsonl.gz", 24, false).await;
        assert_short_json_lines_read(&source).await;
    });
}

#[test]
fn buffered_gcs_json_lines_refuses_an_oversized_line() {
    faucet_conformance::block_on_large_stack(async {
        let server = CuttingServer::start(jsonl(1), 0, 0).await;
        let source = capped_json_lines_source(&server, "a.jsonl", 24, false).await;
        assert_json_lines_read_fails_before_rows(&source, "max_object_bytes").await;
    });
}

#[test]
fn checksummed_gcs_json_lines_keep_the_whole_object_cap() {
    faucet_conformance::block_on_large_stack(async {
        let server = CuttingServer::start_with_checksum(
            SHORT_JSON_LINES.to_vec(),
            0,
            0,
            Some(SHORT_JSON_LINES_CRC32C),
        )
        .await;
        let capped = capped_json_lines_source(&server, "a.jsonl", 24, true).await;
        assert_json_lines_read_fails_before_rows(&capped, "max_object_bytes").await;
        let fits = capped_json_lines_source(&server, "a.jsonl", 64, true).await;
        assert_short_json_lines_read(&fits).await;
    });
}

#[test]
fn checksummed_gcs_json_lines_fail_before_rows_on_checksum_mismatch() {
    faucet_conformance::block_on_large_stack(async {
        let mut body = SHORT_JSON_LINES.to_vec();
        body[6] = b'5';
        let server =
            CuttingServer::start_with_checksum(body, 0, 0, Some(SHORT_JSON_LINES_CRC32C)).await;
        let source = capped_json_lines_source(&server, "a.jsonl", 64, true).await;
        assert_json_lines_read_fails_before_rows(&source, "checksum").await;
    });
}

#[test]
fn gcs_object_cap_limits_listing_and_reads() {
    faucet_conformance::block_on_large_stack(async {
        let server = CuttingServer::start(b"{\"id\":1}\n".to_vec(), 0, 0).await;
        let config = GcsSourceConfig::new("b")
            .auth(GcsCredentials::Anonymous)
            .storage_host(&server.url);
        let prefix = config.clone().prefix("data/");
        let explicit = config.object_keys(vec!["data/a.jsonl".into(), "data/b.jsonl".into()]);

        for config in [&prefix, &explicit] {
            let zero = config.clone().max_objects(0);
            let source = GcsSource::new(zero.clone()).await.unwrap();
            assert!(source.fetch_all().await.unwrap().is_empty());
            assert!(read_all(&source).await.unwrap().is_empty());

            #[cfg(feature = "arrow")]
            {
                let parquet =
                    GcsSource::new(zero.file_format(faucet_source_gcs::GcsFileFormat::Parquet))
                        .await
                        .unwrap();
                assert!(
                    parquet
                        .stream_batches(&HashMap::new(), 1)
                        .next()
                        .await
                        .is_none()
                );
            }
        }
        assert!(server.seen.lock().unwrap().is_empty());

        for (config, expected_requests) in [(prefix, 2), (explicit, 1)] {
            let source = GcsSource::new(config.max_objects(1)).await.unwrap();
            assert_eq!(
                source.fetch_all().await.unwrap(),
                vec![serde_json::json!({"id": 1})]
            );
            let mut seen = server.seen.lock().unwrap();
            assert_eq!(seen.len(), expected_requests, "{seen:?}");
            if expected_requests == 2 {
                assert_eq!(seen[0].target.split('?').next(), Some(COLLECTION));
            }
            let target = &seen.last().unwrap().target;
            assert!(target.contains("alt=media"), "{target}");
            assert_eq!(
                target.split('?').next(),
                Some("/storage/v1/b/b/o/data%2Fa.jsonl")
            );
            seen.clear();
        }
    });
}

#[test]
fn a_dropped_body_resumes_from_the_last_byte_on_the_same_generation() {
    faucet_conformance::block_on_large_stack(async {
        let body = jsonl(200);
        let total = body.len();
        // Mid-line, so the splice is checked byte for byte.
        let keep = 1_003;
        let server = CuttingServer::start(body, 1, keep).await;
        let source = source(&server, None).await;
        let meter = metered(&source);

        let records = read_all(&source).await.expect("the read resumes");
        let ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, (0..200).collect::<Vec<i64>>());

        let reads = server.media_reads();
        assert_eq!(reads.len(), 2, "{reads:?}");
        assert!(!reads[0].target.contains("generation="), "{reads:?}");
        assert_eq!(reads[0].range, None, "{reads:?}");
        assert!(
            reads[1]
                .target
                .contains(&format!("generation={GENERATION}")),
            "the resume must pin the generation: {reads:?}"
        );
        assert_eq!(reads[1].range, Some((keep, total - 1)), "{reads:?}");

        let usage = meter.snapshot();
        assert_eq!(
            usage.source_retries.get("connection"),
            Some(&1),
            "{usage:?}"
        );
        assert_eq!(usage.source_roundtrips.get("get"), Some(&2), "{usage:?}");
    });
}

#[test]
fn a_body_that_drops_often_but_keeps_arriving_is_read_to_the_end() {
    faucet_conformance::block_on_large_stack(async {
        let body = jsonl(200);
        let cuts = body.len() / 100;
        assert!(
            cuts > 6,
            "the body must drop more often than the limit: {cuts}"
        );
        let server = CuttingServer::start(body, usize::MAX, 100).await;
        let source = source(&server, Some(1)).await;
        let records = tokio::time::timeout(std::time::Duration::from_secs(60), read_all(&source))
            .await
            .expect("the read must end")
            .expect("every drop followed new bytes, so the read completes");
        assert_eq!(records.len(), 200);
        assert!(server.media_reads().len() > 6);
    });
}

#[test]
fn a_body_that_keeps_dropping_fails_after_the_configured_resumes() {
    faucet_conformance::block_on_large_stack(async {
        for (configured, resumes) in [(Some(0), 0), (Some(2), 2), (None, 3)] {
            let server = CuttingServer::start(jsonl(200), usize::MAX, 0).await;
            let source = source(&server, configured).await;
            let meter = metered(&source);

            let outcome =
                tokio::time::timeout(std::time::Duration::from_secs(30), read_all(&source))
                    .await
                    .expect("the read must end, not loop");
            let err = outcome.expect_err("a body that never completes must fail the read");
            assert!(
                matches!(err, faucet_core::FaucetError::Source(_)),
                "{configured:?}: {err:?}"
            );

            let reads = server.media_reads();
            assert_eq!(reads.len(), 1 + resumes, "{configured:?}: {reads:?}");
            let usage = meter.snapshot();
            assert_eq!(
                usage.source_retries.get("connection").copied().unwrap_or(0),
                resumes as u64,
                "{configured:?}: {usage:?}"
            );
        }
    });
}

#[cfg(feature = "arrow")]
#[test]
fn a_dropped_parquet_range_resumes() {
    faucet_conformance::block_on_large_stack(async {
        let rows: Vec<_> = (0..500)
            .map(|i| serde_json::json!({"id": i, "pad": "x".repeat(40)}))
            .collect();
        let batch = faucet_core::columnar::values_to_record_batch_inferred(&rows).unwrap();
        let mut body = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut body, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let server = CuttingServer::start(body, 1, 3).await;
        let source = GcsSource::new(
            GcsSourceConfig::new("b")
                .auth(GcsCredentials::Anonymous)
                .storage_host(&server.url)
                .object_keys(vec!["a.parquet".into()])
                .file_format(faucet_source_gcs::GcsFileFormat::Parquet),
        )
        .await
        .expect("source builds offline");
        let meter = metered(&source);

        let records = read_all(&source).await.expect("the range resumes");
        let ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, (0..500).collect::<Vec<i64>>());

        let reads = server.media_reads();
        let (first, resumed) = (reads[0].range.unwrap(), reads[1].range.unwrap());
        assert_eq!(resumed, (first.0 + 3, first.1), "{reads:?}");
        assert!(
            reads
                .iter()
                .all(|r| r.target.contains(&format!("generation={GENERATION}"))),
            "{reads:?}"
        );
        let usage = meter.snapshot();
        assert_eq!(
            usage.source_retries.get("connection"),
            Some(&1),
            "{usage:?}"
        );
    });
}

#[cfg(all(feature = "file-format-avro", feature = "arrow"))]
#[test]
fn invalid_avro_arrow_schema_fails_before_listing() {
    faucet_conformance::block_on_large_stack(async {
        let server = CuttingServer::start(Vec::new(), 0, 0).await;
        let mut cfg = GcsSourceConfig::new("b")
            .auth(GcsCredentials::Anonymous)
            .storage_host(&server.url)
            .prefix("data/")
            .file_format(faucet_source_gcs::GcsFileFormat::Avro);
        cfg.avro.schema =
            Some(serde_json::json!({"type": "record", "name": "Invalid", "fields": 42}));
        let source = GcsSource::new(cfg).await.unwrap();
        let context = HashMap::new();
        let mut pages = source.stream_batches(&context, 1);
        let err = pages.next().await.unwrap().unwrap_err();
        assert!(
            matches!(&err, faucet_core::FaucetError::Config(message) if message.contains("avro.schema")),
            "{err}"
        );
        assert!(pages.next().await.is_none());
        assert!(server.seen.lock().unwrap().is_empty());
    });
}
