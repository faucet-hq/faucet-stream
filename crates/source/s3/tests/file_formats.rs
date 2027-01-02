//! Read the shared file formats out of a real S3-compatible endpoint (#604).
//!
//! `read_object_decoded` is the whole-object path: CSV, XML and Excel are read in
//! one piece and decoded through `faucet_core::file_format` before the page
//! loop chunks them. A unit test of the decoder says nothing about whether
//! the object body reaches it, which is what these cover.
#![cfg(feature = "file-format-csv")]
#![allow(unsafe_code)] // tests set process environment variables

use std::collections::HashMap;

use aws_config::BehaviorVersion;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::{Client, Config as S3Config};
use faucet_core::Source;
use faucet_core::file_format::{FileFormat, FormatOptions, encode};
use faucet_source_s3::{S3FileFormat, S3Source, S3SourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::minio::MinIO;

/// Chainguard's maintained MinIO build: the upstream images stopped being
/// pullable (#694). Same server binary and CLI.
const MINIO_IMAGE_NAME: &str = "cgr.dev/chainguard/minio";
const MINIO_IMAGE_TAG: &str = "latest";
const ACCESS_KEY: &str = "minioadmin";
const SECRET_KEY: &str = "minioadmin";
const REGION: &str = "us-east-1";
const TEST_BUCKET: &str = "faucet-source-s3-formats";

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

async fn seed(endpoint: &str, objects: &[(String, Vec<u8>)]) {
    let creds = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test");
    let sdk_config = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(REGION))
        .endpoint_url(endpoint)
        .credentials_provider(creds)
        .load()
        .await;
    let client = Client::from_conf(
        S3Config::from(&sdk_config)
            .to_builder()
            .force_path_style(true)
            .build(),
    );
    client
        .create_bucket()
        .bucket(TEST_BUCKET)
        .send()
        .await
        .expect("create bucket");
    for (key, body) in objects {
        client
            .put_object()
            .bucket(TEST_BUCKET)
            .key(key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await
            .expect("put object");
    }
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

async fn drain(src: &S3Source) -> Vec<Value> {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 0);
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        out.extend(page.expect("page").records);
    }
    out
}

fn records() -> Vec<Value> {
    vec![
        json!({"id": "1", "name": "ada"}),
        json!({"id": "2", "name": "grace"}),
    ]
}

/// Seed one object encoded with the shared writer — the bytes a faucet sink
/// would have produced — then read it back through the source.
async fn round_trip(fmt: S3FileFormat, shared: FileFormat, key: &str) {
    let body = encode(&records(), shared, &FormatOptions::default()).expect("encode fixture");
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, &[(key.to_string(), body)]).await;
    let src = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .file_format(fmt)
            .with_batch_size(0),
    )
    .await;
    assert_eq!(drain(&src).await, records(), "{shared:?} did not read back");
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_objects_are_decoded() {
    round_trip(S3FileFormat::Csv, FileFormat::Csv, "rows.csv").await;
}

#[cfg(feature = "file-format-xml")]
#[tokio::test(flavor = "multi_thread")]
async fn xml_objects_are_decoded() {
    round_trip(S3FileFormat::Xml, FileFormat::Xml, "rows.xml").await;
}

#[cfg(feature = "file-format-excel")]
#[tokio::test(flavor = "multi_thread")]
async fn xlsx_objects_are_decoded() {
    round_trip(S3FileFormat::Xlsx, FileFormat::Xlsx, "rows.xlsx").await;
}

/// A non-default dialect has to reach the decoder, or every row parses as a
/// single column and the run looks successful.
#[tokio::test(flavor = "multi_thread")]
async fn the_configured_csv_dialect_is_honoured() {
    let (_c, endpoint) = start_minio().await;
    seed(
        &endpoint,
        &[("semis.csv".to_string(), b"id;name\n1;ada\n".to_vec())],
    )
    .await;
    let mut cfg = S3SourceConfig::new(TEST_BUCKET)
        .file_format(S3FileFormat::Csv)
        .with_batch_size(0);
    cfg.csv = faucet_core::CsvOptions {
        delimiter: ";".into(),
        has_headers: true,
        ..Default::default()
    };
    let src = build_source(&endpoint, cfg).await;
    assert_eq!(drain(&src).await, vec![json!({"id": "1", "name": "ada"})]);
}

/// Decoded records chunk into pages exactly as a JSON array's do.
#[tokio::test(flavor = "multi_thread")]
async fn decoded_records_chunk_at_the_batch_size() {
    let rows: Vec<Value> = (1..=5).map(|i| json!({"id": i.to_string()})).collect();
    let body = encode(&rows, FileFormat::Csv, &FormatOptions::default()).expect("encode");
    let (_c, endpoint) = start_minio().await;
    seed(&endpoint, &[("many.csv".to_string(), body)]).await;
    let src = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .file_format(S3FileFormat::Csv)
            .with_batch_size(2),
    )
    .await;

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = src.stream_pages(&ctx, 2);
    let mut sizes = Vec::new();
    let mut total = 0;
    while let Some(page) = pages.next().await {
        let n = page.expect("page").records.len();
        sizes.push(n);
        total += n;
    }
    assert_eq!(total, 5);
    assert_eq!(
        sizes,
        vec![2, 2, 1],
        "a trailing partial page is still emitted"
    );
}

/// Avro and ORC objects (#719): every object in the prefix is resolved against
/// the first one's schema, on the row path and the columnar path alike.
#[cfg(all(feature = "file-format-avro", feature = "file-format-orc"))]
mod containers {
    use super::*;
    use faucet_core::{AvroCodec, AvroOptions, OrcOptions};

    const ORC: &[u8] = include_bytes!("../../../core/tests/fixtures/orc/people.orc");

    fn avro(records: &[Value], codec: AvroCodec) -> Vec<u8> {
        faucet_core::file_format::avro::encode(
            records,
            &AvroOptions {
                schema: None,
                codec,
                ..Default::default()
            },
        )
        .expect("encode avro")
    }

    async fn columnar_rows(src: &S3Source) -> usize {
        let ctx = HashMap::new();
        assert!(src.supports_columnar());
        let mut batches = src.stream_batches(&ctx, 0);
        let mut n = 0;
        while let Some(page) = batches.next().await {
            n += page.expect("columnar page").num_rows();
        }
        n
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_mixed_avro_prefix_reads_as_one_shape() {
        let (_c, endpoint) = start_minio().await;
        seed(
            &endpoint,
            &[
                (
                    "avro/a.avro".into(),
                    avro(&[json!({"id": 1, "name": "a"})], AvroCodec::Null),
                ),
                (
                    "avro/b.avro".into(),
                    avro(&[json!({"id": 2, "name": "b"})], AvroCodec::Snappy),
                ),
                (
                    "avro/c.avro".into(),
                    avro(&[json!({"id": 3, "name": "c"})], AvroCodec::Zstd),
                ),
                (
                    "avro/d.avro".into(),
                    avro(&[json!({"id": 4, "name": "d"})], AvroCodec::Deflate),
                ),
                (
                    "bad/a.avro".into(),
                    avro(&[json!({"id": 1})], AvroCodec::Null),
                ),
                (
                    "bad/b.avro".into(),
                    avro(&[json!({"id": "x"})], AvroCodec::Null),
                ),
            ],
        )
        .await;
        let cfg = S3SourceConfig::new(TEST_BUCKET)
            .prefix("avro/")
            .file_format(S3FileFormat::Avro)
            .with_batch_size(2);
        let src = build_source(&endpoint, cfg).await;
        let want: Vec<Value> = ["a", "b", "c", "d"]
            .iter()
            .enumerate()
            .map(|(i, n)| json!({"id": i + 1, "name": n}))
            .collect();
        assert_eq!(drain(&src).await, want);
        assert_eq!(
            src.fetch_with_context(&HashMap::new())
                .await
                .expect("fetch"),
            want
        );
        assert_eq!(columnar_rows(&src).await, 4);

        let bad = build_source(
            &endpoint,
            S3SourceConfig::new(TEST_BUCKET)
                .prefix("bad/")
                .file_format(S3FileFormat::Avro),
        )
        .await;
        let ctx = HashMap::new();
        let mut pages = bad.stream_pages(&ctx, 0);
        let mut err = None;
        while let Some(page) = pages.next().await {
            if let Err(e) = page {
                err = Some(e.to_string());
            }
        }
        let err = err.expect("conflicting schemas fail");
        assert!(
            err.contains("bad/a.avro") && err.contains("bad/b.avro"),
            "{err}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn orc_objects_are_projected() {
        let (_c, endpoint) = start_minio().await;
        seed(&endpoint, &[("orc/p.orc".into(), ORC.to_vec())]).await;
        let mut cfg = S3SourceConfig::new(TEST_BUCKET)
            .prefix("orc/")
            .file_format(S3FileFormat::Orc)
            .with_batch_size(0);
        cfg.orc = OrcOptions {
            columns: Some(vec!["id".into(), "name".into()]),
        };
        let src = build_source(&endpoint, cfg.with_batch_size(1)).await;
        let rows = drain(&src).await;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2], json!({"id": 3, "name": "grace"}));
        assert_eq!(columnar_rows(&src).await, 3);
    }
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

/// `raw_text` turns each object into one `{key, content}` record. The source
/// is pointed at MinIO by host name, which only works path-style (#967).
#[tokio::test(flavor = "multi_thread")]
async fn raw_text_objects_read_whole_through_a_host_named_endpoint() {
    let (_c, endpoint) = start_minio().await;
    seed(
        &endpoint,
        &[
            (
                "notes/a.txt".to_string(),
                b"first line\nsecond line\n".to_vec(),
            ),
            (
                "notes/b.txt".to_string(),
                "caf\u{e9} \u{2603}".as_bytes().to_vec(),
            ),
        ],
    )
    .await;
    let src = build_source(
        &endpoint.replace("127.0.0.1", "localhost"),
        S3SourceConfig::new(TEST_BUCKET)
            .prefix("notes/")
            .file_format(S3FileFormat::RawText)
            .with_batch_size(0),
    )
    .await;
    let mut got = drain(&src).await;
    got.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
    assert_eq!(
        got,
        vec![
            json!({"key": "notes/a.txt", "content": "first line\nsecond line\n"}),
            json!({"key": "notes/b.txt", "content": "caf\u{e9} \u{2603}"}),
        ]
    );
}

/// The first error a stream of pages ends with.
#[cfg(all(feature = "file-format-avro", feature = "file-format-excel"))]
async fn first_error<S>(mut pages: S) -> faucet_core::FaucetError
where
    S: futures::Stream<Item = Result<faucet_core::StreamPage, faucet_core::FaucetError>> + Unpin,
{
    loop {
        match pages.next().await {
            Some(Ok(_)) => {}
            Some(Err(e)) => return e,
            None => panic!("the stream ended without an error"),
        }
    }
}

#[cfg(all(feature = "file-format-avro", feature = "file-format-excel"))]
#[tokio::test(flavor = "multi_thread")]
async fn objects_that_decode_past_max_decoded_bytes_are_refused() {
    let (_c, endpoint) = start_minio().await;
    let cases = [
        (S3FileFormat::Avro, FileFormat::Avro, "big/a.avro"),
        (S3FileFormat::Xlsx, FileFormat::Xlsx, "big/a.xlsx"),
    ];
    let objects: Vec<(String, Vec<u8>)> = cases
        .iter()
        .map(|(_, shared, key)| {
            let body = encode(&records(), *shared, &FormatOptions::default()).expect("encode");
            (key.to_string(), body)
        })
        .collect();
    seed(&endpoint, &objects).await;
    for (fmt, shared, key) in cases {
        let mut config = S3SourceConfig::new(TEST_BUCKET)
            .file_format(fmt)
            .prefix(key)
            .with_batch_size(0);
        config.max_decoded_bytes = Some(64);
        let src = build_source(&endpoint, config).await;
        let ctx: HashMap<String, Value> = HashMap::new();
        let err = first_error(src.stream_pages(&ctx, 0)).await;
        assert!(
            err.to_string().contains("max_decoded_bytes"),
            "{shared:?}: {err}"
        );
    }
}
