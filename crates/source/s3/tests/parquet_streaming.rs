//! #619 — Parquet objects are read row group at a time, not buffered whole.
//!
//! The row and columnar paths used to pull an entire Parquet object into
//! `Bytes` before decoding, so peak memory was the size of the largest object.
//! These tests pin the replacement through its two observable consequences:
//! records are identical to the buffered path (the ranged reader is correct),
//! and the first page arrives long before the whole object could have been
//! downloaded (it is genuinely incremental).
//!
//! Requires Docker.
#![allow(unsafe_code)] // tests set process environment variables
#![cfg(feature = "arrow")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use aws_config::BehaviorVersion;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::{Client, Config as S3Config};
use faucet_core::Source;
use faucet_source_s3::{S3FileFormat, S3Source, S3SourceConfig};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::minio::MinIO;

/// See the note in `streaming.rs`: MinIO's Docker Hub repository was withdrawn,
/// so the identical pinned release is pulled from Quay.
/// Chainguard's maintained MinIO build: the upstream images stopped being
/// pullable (#694). Same server binary and CLI.
const MINIO_IMAGE_NAME: &str = "cgr.dev/chainguard/minio";
const MINIO_IMAGE_TAG: &str = "latest";
const ACCESS_KEY: &str = "minioadmin";
const SECRET_KEY: &str = "minioadmin";
const REGION: &str = "us-east-1";
const BUCKET: &str = "faucet-parquet-tests";

async fn start_minio() -> (ContainerAsync<MinIO>, String) {
    let container: ContainerAsync<MinIO> = faucet_conformance::containers::start(|| {
        MinIO::default()
            // tmpfs: MinIO refuses writes when the runner disk is nearly full.
            .with_mount(testcontainers_modules::testcontainers::core::Mount::tmpfs_mount("/data"))
            .with_name(MINIO_IMAGE_NAME)
            .with_tag(MINIO_IMAGE_TAG)
            .with_mapped_port(0, testcontainers::core::IntoContainerPort::tcp(9000))
    })
    .await;
    let port = container
        .get_host_port_ipv4(9000)
        .await
        .expect("minio port");
    (container, format!("http://127.0.0.1:{port}"))
}

async fn admin_client(endpoint: &str) -> Client {
    let creds = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test");
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(REGION))
        .endpoint_url(endpoint)
        .credentials_provider(creds)
        .load()
        .await;
    Client::from_conf(
        S3Config::from(&sdk)
            .to_builder()
            .force_path_style(true)
            .build(),
    )
}

/// A Parquet object with `rows` rows split into row groups of `group` rows, so
/// there is something to stream *within* one object.
fn parquet_bytes(rows: i64, group: usize, payload_len: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .build();
    let mut out = Vec::new();
    {
        let mut writer =
            ArrowWriter::try_new(&mut out, schema.clone(), Some(props)).expect("writer");
        // Write in chunks so the test itself does not build one giant array.
        let chunk = group.max(1);
        let mut written = 0i64;
        while written < rows {
            let n = std::cmp::min(chunk as i64, rows - written);
            let ids: Vec<i64> = (written..written + n).collect();
            // Vary the payload so it does not dictionary-compress to nothing —
            // the object has to be big enough for "downloaded it all" and
            // "downloaded a row group" to be distinguishable.
            let payloads: Vec<String> = ids
                .iter()
                .map(|i| format!("{i:0width$}", width = payload_len))
                .collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids.clone())),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .expect("batch");
            writer.write(&batch).expect("write");
            written += n;
        }
        writer.close().expect("close");
    }
    out
}

#[allow(clippy::disallowed_methods)] // a test waits for its container
async fn seed(endpoint: &str, key: &str, body: Vec<u8>) {
    let client = admin_client(endpoint).await;
    // The bucket may already exist when a test seeds twice; a fresh MinIO can
    // also refuse the first request, so retry until it answers.
    for _ in 0..20 {
        match client.create_bucket().bucket(BUCKET).send().await {
            Ok(_) => break,
            Err(e) => {
                let code = e.as_service_error().and_then(|s| {
                    aws_sdk_s3::error::ProvideErrorMetadata::code(s).map(str::to_string)
                });
                if matches!(
                    code.as_deref(),
                    Some("BucketAlreadyOwnedByYou" | "BucketAlreadyExists")
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(ByteStream::from(body))
        .send()
        .await
        .expect("put object");
}

async fn build_source(endpoint: &str, config: S3SourceConfig) -> S3Source {
    set_test_env();
    S3Source::new(
        config
            .endpoint_url(endpoint.to_string())
            .region(REGION.to_string()),
    )
    .await
    .expect("S3Source::new")
}

fn config(batch: usize) -> S3SourceConfig {
    S3SourceConfig::new(BUCKET)
        .file_format(S3FileFormat::Parquet)
        .with_batch_size(batch)
}

async fn collect_ids(source: &S3Source, batch: usize) -> Vec<i64> {
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, batch);
    let mut ids = Vec::new();
    while let Some(page) = pages.next().await {
        for record in page.expect("page ok").records {
            ids.push(record["id"].as_i64().expect("id"));
        }
    }
    ids
}

#[derive(Clone, Copy)]
enum RangeReply {
    Exact,
    MissingInterval,
    WrongSize,
    ShortBody,
}

async fn ranged_object_server(reply: RangeReply) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let data = parquet_bytes(3, 2, 4);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut read = [0_u8; 4096];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let n = socket.read(&mut read).await.unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&read[..n]);
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            let (status, range_header, length, body) = if request.contains("list-type=2") {
                let xml = format!(
                    r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                    <IsTruncated>false</IsTruncated><Contents>
                    <Key>rows.parquet</Key><Size>{}</Size></Contents></ListBucketResult>"#,
                    data.len()
                );
                ("200 OK", String::new(), xml.len(), xml.into_bytes())
            } else if request.starts_with("head ") {
                ("200 OK", String::new(), data.len(), Vec::new())
            } else {
                assert!(request.lines().any(|line| line == "if-match: \"fixture\""));
                let interval = request
                    .lines()
                    .find_map(|line| line.strip_prefix("range: bytes="))
                    .unwrap();
                let (first, last) = interval.split_once('-').unwrap();
                let first: usize = first.parse().unwrap();
                let last: usize = last.parse().unwrap();
                let range_header = match reply {
                    RangeReply::MissingInterval => String::new(),
                    RangeReply::WrongSize => {
                        format!("Content-Range: bytes {first}-{last}/{}\r\n", data.len() + 1)
                    }
                    _ => format!("Content-Range: bytes {first}-{last}/{}\r\n", data.len()),
                };
                let mut body = data[first..=last].to_vec();
                if matches!(reply, RangeReply::ShortBody) {
                    body.pop();
                }
                ("206 Partial Content", range_header, body.len(), body)
            };
            let header = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {length}\r\n{range_header}\
                 ETag: \"fixture\"\r\nConnection: close\r\n\r\n"
            );
            if socket.write_all(header.as_bytes()).await.is_ok() {
                let _ = socket.write_all(&body).await;
            }
        }
    });
    endpoint
}

#[tokio::test]
async fn s3_range_response_matches_the_request() {
    for (reply, expected_error) in [
        (RangeReply::Exact, None),
        (RangeReply::MissingInterval, Some("Content-Range")),
        (RangeReply::WrongSize, Some("Content-Range")),
        (RangeReply::ShortBody, Some("object is truncated")),
    ] {
        let source = S3Source::new(
            config(2)
                .endpoint_url(ranged_object_server(reply).await)
                .region(REGION.to_string())
                .credentials(faucet_source_s3::S3Credentials::Anonymous),
        )
        .await
        .unwrap();
        let ctx = HashMap::new();
        let mut batches = source.stream_batches(&ctx, 2);
        if let Some(expected) = expected_error {
            let mut rows = source.stream_pages(&ctx, 2);
            let row_error = rows.next().await.unwrap().err().unwrap().to_string();
            let batch_error = batches.next().await.unwrap().err().unwrap().to_string();
            for error in [row_error, batch_error] {
                assert!(
                    error.contains("rows.parquet") && error.contains(expected),
                    "{error}"
                );
            }
        } else {
            assert_eq!(collect_ids(&source, 2).await, vec![0, 1, 2]);
            let mut ids = Vec::new();
            while let Some(batch) = batches.next().await {
                let values = faucet_core::record_batch_to_values(&batch.unwrap().batch).unwrap();
                ids.extend(values.iter().map(|row| row["id"].as_i64().unwrap()));
            }
            assert_eq!(ids, vec![0, 1, 2]);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ranged_reader_yields_exactly_what_the_buffered_reader_did() {
    // Correctness first: a byte-range reader that got an offset wrong would
    // produce plausible-looking but wrong rows, which is the worst outcome
    // available here. `verify_checksum` forces the old whole-object path, so
    // the two can be compared directly on the same object.
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "cmp.parquet", parquet_bytes(20_000, 1_000, 40)).await;

    let ranged = build_source(&endpoint, config(500)).await;
    let meter = Arc::new(faucet_core::UsageMeter::new());
    ranged.set_roundtrip_recorder(Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "s3",
        )
        .with_meter(meter.clone()),
    ));
    let streamed = collect_ids(&ranged, 500).await;
    let ops = meter.snapshot().source_roundtrips;
    assert!(ops.get("list").is_some_and(|n| *n >= 1), "{ops:?}");
    assert!(ops.get("head").is_some_and(|n| *n >= 1), "{ops:?}");
    assert!(ops.get("get").is_some_and(|n| *n >= 1), "{ops:?}");
    let buffered = collect_ids(
        &build_source(&endpoint, config(500).verify_checksum(true)).await,
        500,
    )
    .await;

    assert_eq!(streamed.len(), 20_000, "every row must arrive");
    assert_eq!(
        streamed,
        (0..20_000).collect::<Vec<i64>>(),
        "rows must stay in file order"
    );
    assert_eq!(
        streamed, buffered,
        "the ranged reader disagrees with the whole-object reader"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_page_arrives_without_downloading_the_whole_object() {
    // The memory claim, measured through the consequence a test can see: the
    // buffered path cannot produce a record until the entire body has arrived,
    // so on a large object its first page is dramatically later. If this ever
    // reverts to whole-object buffering, the two become indistinguishable.
    let (_c, endpoint) = start_minio().await;
    // ~200k rows x a 200-char payload: large enough that downloading all of it
    // is clearly separable from downloading one 5k-row group.
    seed(&endpoint, "big.parquet", parquet_bytes(200_000, 5_000, 200)).await;

    async fn time_to_first_page(source: &S3Source, batch: usize) -> Duration {
        let ctx: HashMap<String, serde_json::Value> = HashMap::new();
        let started = Instant::now();
        let mut pages = source.stream_pages(&ctx, batch);
        let first = pages.next().await.expect("a first page");
        first.expect("the first page reads");
        started.elapsed()
    }

    let streaming = build_source(&endpoint, config(1_000)).await;
    let buffering = build_source(&endpoint, config(1_000).verify_checksum(true)).await;
    // Untimed warm-up so neither measurement pays credential resolution or
    // connection setup.
    time_to_first_page(&streaming, 1_000).await;
    time_to_first_page(&buffering, 1_000).await;

    let streamed = time_to_first_page(&streaming, 1_000).await;
    let buffered = time_to_first_page(&buffering, 1_000).await;

    assert!(
        streamed < buffered,
        "the first page took {streamed:?} streaming and {buffered:?} buffering the whole \
         object — no faster, so the read is not incremental (#619)"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_columnar_path_streams_row_groups_and_bounds_the_batch() {
    // `stream_batches` is the Arrow-native path a parquet -> parquet/delta
    // chain uses. It must stream the same way, and honour `batch_size` so one
    // huge row group is still decoded in steps.
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "col.parquet", parquet_bytes(12_000, 6_000, 40)).await;

    let source = build_source(&endpoint, config(1_000)).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_batches(&ctx, 1_000);

    let mut rows = 0usize;
    let mut batches = 0usize;
    while let Some(page) = pages.next().await {
        let page = page.expect("columnar page ok");
        assert!(
            page.batch.num_rows() <= 1_000,
            "a batch of {} rows ignores batch_size, so a single row group would be decoded \
             whole",
            page.batch.num_rows()
        );
        rows += page.batch.num_rows();
        batches += 1;
    }
    assert_eq!(rows, 12_000);
    assert!(
        batches >= 12,
        "12_000 rows at batch_size 1_000 must arrive in at least 12 batches, got {batches}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schema_mismatch_between_objects_is_still_caught() {
    // The streaming path gets its schema from the footer rather than from a
    // decoded object, so the cross-object consistency check had to be re-wired.
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "m-a.parquet", parquet_bytes(100, 50, 10)).await;

    // A second object with a different schema.
    let other = {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        let mut out = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut out, schema.clone(), None).expect("writer");
            w.write(
                &RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64, 2]))])
                    .expect("batch"),
            )
            .expect("write");
            w.close().expect("close");
        }
        out
    };
    seed(&endpoint, "m-b.parquet", other).await;

    let source = build_source(&endpoint, config(100)).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_batches(&ctx, 100);

    let mut err = None;
    while let Some(page) = pages.next().await {
        if let Err(e) = page {
            err = Some(e);
            break;
        }
    }
    let err = err.expect("a divergent schema must fail the columnar stream");
    assert!(
        err.to_string().contains("schema mismatch"),
        "the failure must name the problem: {err}"
    );
}

/// `parquet.columns` (#777) projects on both the ranged and the buffered
/// path, and an unknown column is an error naming the object.
#[tokio::test(flavor = "multi_thread")]
async fn parquet_columns_project_on_both_read_paths() {
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "proj/a.parquet", parquet_bytes(50, 10, 8)).await;
    for buffered in [false, true] {
        let source = build_source(
            &endpoint,
            config(20)
                .prefix("proj/")
                .verify_checksum(buffered)
                .parquet_columns(["id"]),
        )
        .await;
        let rows = source.fetch_all().await.expect("fetch");
        assert_eq!(rows.len(), 50);
        assert!(
            rows.iter()
                .all(|r| r.as_object().unwrap().keys().eq(["id"])),
            "buffered={buffered}: only the projected column"
        );
        let ctx: HashMap<String, serde_json::Value> = HashMap::new();
        let mut batches = source.stream_batches(&ctx, 20);
        while let Some(b) = batches.next().await {
            assert_eq!(b.expect("batch").batch.num_columns(), 1);
        }
    }
    let source = build_source(
        &endpoint,
        config(20).prefix("proj/").parquet_columns(["nope"]),
    )
    .await;
    let err = source.fetch_all().await.unwrap_err().to_string();
    assert!(
        err.contains("`nope`") && err.contains("proj/a.parquet"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_ranges_respect_max_object_bytes() {
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "big.parquet", parquet_bytes(4_000, 4_000, 100)).await;
    let mut capped = config(1_000);
    capped.max_object_bytes = 64 * 1024;
    let source = build_source(&endpoint, capped).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1_000);
    let e = loop {
        match pages.next().await.expect("the capped read fails") {
            Ok(_) => continue,
            Err(e) => break e.to_string(),
        }
    };
    assert!(
        e.contains("big.parquet") && e.contains("max_object_bytes"),
        "{e}"
    );
    assert_eq!(
        collect_ids(&build_source(&endpoint, config(1_000)).await, 1_000)
            .await
            .len(),
        4_000
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_object_replaced_mid_read_fails_rather_than_mixing_versions() {
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "swap.parquet", parquet_bytes(5_000, 500, 10)).await;
    let source = build_source(&endpoint, config(500)).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 500);
    let first = pages.next().await.expect("a page").expect("page ok");
    assert_eq!(first.records[0]["id"], 0);
    seed(&endpoint, "swap.parquet", parquet_bytes(5_000, 500, 11)).await;
    let mut error = None;
    while let Some(page) = pages.next().await {
        if let Err(e) = page {
            error = Some(e.to_string());
            break;
        }
    }
    let error = error.expect("a replaced object must fail the read");
    assert!(error.contains("replaced"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn objects_differing_only_in_writer_metadata_read_as_one_schema() {
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, "w-a.parquet", parquet_bytes(10, 10, 4)).await;
    let tagged = {
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, false),
            ])
            .with_metadata(HashMap::from([(
                "pandas".to_string(),
                "{\"index_columns\":[]}".to_string(),
            )])),
        );
        let mut out = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut out, schema.clone(), None).expect("writer");
            w.write(
                &RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![100i64])),
                        Arc::new(StringArray::from(vec!["x"])),
                    ],
                )
                .expect("batch"),
            )
            .expect("write");
            w.close().expect("close");
        }
        out
    };
    seed(&endpoint, "w-b.parquet", tagged).await;

    let source = build_source(&endpoint, config(100)).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_batches(&ctx, 100);
    let mut rows = 0;
    while let Some(page) = pages.next().await {
        rows += page
            .expect("writer metadata is not a schema difference")
            .batch
            .num_rows();
    }
    assert_eq!(rows, 11);
}

/// Set the AWS variables every test in this binary shares, once per process:
/// `setenv` racing another thread's `getenv` is undefined behaviour even when
/// both sides write the same value.
fn set_test_env() {
    static ENV: std::sync::Once = std::sync::Once::new();
    // SAFETY: the writes run once, before any client in this binary reads the
    // variables (every caller blocks on the `Once` until they are done), and
    // std's own environment reads take the same lock as these writes.
    ENV.call_once(|| unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", ACCESS_KEY);
        std::env::set_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY);
        std::env::set_var("AWS_DEFAULT_REGION", REGION);
    });
}
