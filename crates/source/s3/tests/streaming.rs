//! Integration tests for `S3Source::stream_pages` against a real
//! S3-compatible endpoint (MinIO) via testcontainers.
//!
//! These tests require Docker. Each test boots its own container and seeds
//! its own bucket so they are fully isolated and safe to run in parallel.
#![allow(unsafe_code)] // tests set process environment variables

use aws_config::BehaviorVersion;
use aws_sdk_s3::config::Credentials;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::{Client, Config as S3Config};
use faucet_core::{DEFAULT_BATCH_SIZE, Source};
use faucet_source_s3::{S3FileFormat, S3Source, S3SourceConfig};
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::minio::MinIO;
use tokio::net::TcpListener;

/// MinIO's Docker Hub repository was withdrawn (September 2026): pulling
/// `minio/minio` fails with "repository does not exist / access denied". The
/// identical pinned release remains published on Quay, so only the module's
/// default image *name* is overridden — tag, cmd, and wait behavior stay
/// those of `testcontainers_modules::minio`.
/// Chainguard's maintained MinIO build: the upstream images stopped being
/// pullable (#694). Same server binary and CLI.
const MINIO_IMAGE_NAME: &str = "cgr.dev/chainguard/minio";
const MINIO_IMAGE_TAG: &str = "latest";

const ACCESS_KEY: &str = "minioadmin";
const SECRET_KEY: &str = "minioadmin";
const REGION: &str = "us-east-1";
const TEST_BUCKET: &str = "faucet-stream-tests";

/// Start a MinIO container and return the container handle plus the
/// `http://host:port` endpoint URL. The container is kept alive by the
/// returned handle; drop it to stop the container.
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
    let endpoint = format!("http://127.0.0.1:{port}");
    (container, endpoint)
}

/// Build a path-style aws-sdk-s3 client pointed at the MinIO endpoint.
/// MinIO does not implement virtual-host-style addressing, so all callers
/// must force path style.
async fn build_admin_client(endpoint: &str) -> Client {
    let creds = Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test");
    let sdk_config = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(REGION))
        .endpoint_url(endpoint)
        .credentials_provider(creds)
        .load()
        .await;
    let s3_config = S3Config::from(&sdk_config)
        .to_builder()
        .force_path_style(true)
        .build();
    Client::from_conf(s3_config)
}

/// Create the test bucket and upload every `(key, body)` pair to it.
async fn seed_bucket(endpoint: &str, objects: &[(String, String)]) {
    // Point the SDK at the MinIO endpoint with admin credentials.
    let client = build_admin_client(endpoint).await;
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
            .body(ByteStream::from(body.clone().into_bytes()))
            .send()
            .await
            .expect("put object");
    }
}

/// Build an `S3Source` configured against MinIO. Credentials are passed via
/// env vars because the source's `build_client` honours the standard AWS
/// credential chain and has no field for inline credentials.
async fn build_source(endpoint: &str, config: S3SourceConfig) -> S3Source {
    set_test_env();
    let config = config
        .endpoint_url(endpoint.to_string())
        .region(REGION.to_string());
    S3Source::new(config).await.expect("S3Source::new")
}

/// Build a JSONL body with `n` records of `{"id": i}` for `i = 1..=n`.
fn jsonl_body(start: i64, end_inclusive: i64) -> String {
    let mut out = String::new();
    for i in start..=end_inclusive {
        out.push_str(&format!("{{\"id\":{i}}}\n"));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_chunks_jsonl_lines_into_batch_sized_pages() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[("data.jsonl".to_string(), jsonl_body(1, 10_000))],
    )
    .await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(1000);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);

    let mut page_count = 0;
    let mut total = 0;
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        page_count += 1;
        total += page.records.len();
        assert_eq!(
            page.records.len(),
            1000,
            "every page must be batch_size when total is a multiple"
        );
        assert!(
            page.bookmark.is_none(),
            "S3 source has no incremental mode; bookmark must be None"
        );
    }

    assert_eq!(page_count, 10, "10_000 / 1000 = 10 pages");
    assert_eq!(total, 10_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_flattens_across_multiple_jsonl_objects() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("a.jsonl".to_string(), jsonl_body(1, 700)),
            ("b.jsonl".to_string(), jsonl_body(701, 1400)),
            ("c.jsonl".to_string(), jsonl_body(1401, 2100)),
        ],
    )
    .await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(500);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 500);

    let mut sizes = Vec::new();
    let mut ids: Vec<i64> = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
        for r in &page.records {
            ids.push(r["id"].as_i64().expect("id"));
        }
    }

    // 2100 records at batch_size 500 → 4 full pages + 1 page of 100.
    // Pages are emitted as lines flow across object boundaries, so we
    // assert on the *shape* (size sequence and total).
    assert_eq!(sizes, vec![500, 500, 500, 500, 100], "flattened page sizes");
    assert_eq!(ids.len(), 2100);

    ids.sort_unstable();
    let expected: Vec<i64> = (1..=2100).collect();
    assert_eq!(ids, expected, "all ids preserved across object flattening");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_partial_final_page() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[("data.jsonl".to_string(), jsonl_body(1, 2_500))],
    )
    .await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(1000);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);

    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
    }
    assert_eq!(sizes, vec![1000, 1000, 500], "partial trailing page");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_batch_size_zero_emits_one_page_per_object() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("a.jsonl".to_string(), jsonl_body(1, 100)),
            ("b.jsonl".to_string(), jsonl_body(101, 350)),
            ("c.jsonl".to_string(), jsonl_body(351, 351)),
        ],
    )
    .await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(0);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);

    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
    }
    sizes.sort_unstable();

    // batch_size = 0 → one page per object. Object key listing order is
    // alphabetical for MinIO/S3, but we sort so the assertion does not
    // depend on listing order.
    let mut expected = vec![100, 250, 1];
    expected.sort_unstable();
    assert_eq!(
        sizes, expected,
        "one page per object, no within-object chunking"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_preserves_row_contents() {
    let (_container, endpoint) = start_minio().await;
    let body = "{\"id\":1,\"name\":\"alpha\"}\n\
                {\"id\":2,\"name\":\"beta\"}\n\
                {\"id\":3,\"name\":\"gamma\"}\n";
    seed_bucket(&endpoint, &[("items.jsonl".to_string(), body.to_string())]).await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(2);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);

    let mut all = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        all.extend(page.records);
    }

    assert_eq!(all.len(), 3);
    assert_eq!(all[0]["id"], 1);
    assert_eq!(all[0]["name"], "alpha");
    assert_eq!(all[2]["name"], "gamma");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_empty_result_yields_no_pages() {
    let (_container, endpoint) = start_minio().await;
    // Create an empty bucket.
    seed_bucket(&endpoint, &[]).await;

    let config = S3SourceConfig::new(TEST_BUCKET).with_batch_size(DEFAULT_BATCH_SIZE);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, DEFAULT_BATCH_SIZE);

    let mut page_count = 0;
    while let Some(page) = pages.next().await {
        let _ = page.expect("page ok");
        page_count += 1;
    }
    assert_eq!(page_count, 0, "empty bucket must yield zero pages");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_json_array_chunks_records() {
    let (_container, endpoint) = start_minio().await;
    let mut elements = Vec::new();
    for i in 1..=2500 {
        elements.push(serde_json::json!({"id": i}));
    }
    let body = serde_json::to_string(&serde_json::Value::Array(elements)).unwrap();
    seed_bucket(&endpoint, &[("data.json".to_string(), body)]).await;

    let config = S3SourceConfig::new(TEST_BUCKET)
        .file_format(S3FileFormat::JsonArray)
        .with_batch_size(1000);
    let source = build_source(&endpoint, config).await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);

    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
    }
    assert_eq!(
        sizes,
        vec![1000, 1000, 500],
        "JSON-array source chunked into batch_size pages with a partial tail"
    );
}

/// Catches the "buffered-then-chunked" anti-pattern on the JSONL path.
///
/// The default trait `stream_pages` impl materialises the full result via
/// `fetch_with_context_incremental` before any page is yielded; the true
/// streaming impl emits the first page as soon as `batch_size` lines have
/// been parsed off the wire.
///
/// For a large JSONL object on MinIO (running on the same host), the
/// difference is observable: stopping after the first page should arrive
/// in well under the full-drain time.
#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_first_page_completes_without_parsing_full_object() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[("big.jsonl".to_string(), jsonl_body(1, 200_000))],
    )
    .await;

    // Reference: full drain time.
    let config_full = S3SourceConfig::new(TEST_BUCKET).with_batch_size(1000);
    let source = build_source(&endpoint, config_full).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let start = Instant::now();
    let mut full_pages = source.stream_pages(&ctx, 1000);
    while let Some(page) = full_pages.next().await {
        let _ = page.expect("page ok");
    }
    let full_elapsed = start.elapsed();
    drop(full_pages);
    drop(source);

    // First-page time: a true streaming impl yields after parsing 1000
    // lines, not all 200k.
    let config_first = S3SourceConfig::new(TEST_BUCKET).with_batch_size(1000);
    let source = build_source(&endpoint, config_first).await;
    let start = Instant::now();
    let mut first_pages = source.stream_pages(&ctx, 1000);
    let first_page = first_pages
        .next()
        .await
        .expect("first page exists")
        .expect("page ok");
    let first_elapsed = start.elapsed();
    drop(first_pages);
    assert_eq!(first_page.records.len(), 1000);

    assert!(
        first_elapsed * 2 < full_elapsed,
        "first page should arrive without parsing the full object; \
         first page took {first_elapsed:?}, full drain took {full_elapsed:?}"
    );
}

// ── Dataset discovery (#211) ────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn discover_enumerates_common_prefixes() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("raw/orders/part-1.jsonl".to_string(), jsonl_body(1, 3)),
            ("raw/orders/part-2.jsonl".to_string(), jsonl_body(4, 6)),
            ("raw/users/part-1.jsonl".to_string(), jsonl_body(1, 3)),
        ],
    )
    .await;

    let config = S3SourceConfig::new(TEST_BUCKET).prefix("raw/");
    let source = build_source(&endpoint, config).await;

    assert!(source.supports_discover());
    let datasets = source.discover().await.expect("discover");
    let names: Vec<&str> = datasets.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(names, vec!["raw/orders/", "raw/users/"]);
    for d in &datasets {
        assert_eq!(d.kind, "prefix");
        assert_eq!(d.config_patch["prefix"], d.name.as_str());
        assert!(d.schema.is_none());
        assert!(d.estimated_rows.is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn discover_falls_back_to_objects_under_leaf_prefix() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("raw/orders/part-1.jsonl".to_string(), jsonl_body(1, 3)),
            ("raw/orders/part-2.jsonl".to_string(), jsonl_body(4, 6)),
            ("raw/orders/_SUCCESS".to_string(), String::new()),
            ("raw/orders/day=1_$folder$".to_string(), String::new()),
        ],
    )
    .await;

    // Markers the run would skip are not offered as datasets (#862 L-161).
    let config = S3SourceConfig::new(TEST_BUCKET).prefix("raw/orders/");
    let source = build_source(&endpoint, config).await;

    let datasets = source.discover().await.expect("discover");
    let names: Vec<&str> = datasets.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["raw/orders/part-1.jsonl", "raw/orders/part-2.jsonl"]
    );
    for d in &datasets {
        assert_eq!(d.kind, "object");
        assert_eq!(d.config_patch["prefix"], d.name.as_str());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn discovered_object_rows_read_only_their_own_object() {
    // `raw/a.json` is a string prefix of `raw/a.jsonl`; a row selecting the
    // first by prefix alone would also read the second, duplicating it.
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("raw/a.json".to_string(), jsonl_body(1, 2)),
            ("raw/a.jsonl".to_string(), jsonl_body(10, 12)),
        ],
    )
    .await;

    let source = build_source(&endpoint, S3SourceConfig::new(TEST_BUCKET).prefix("raw/")).await;
    let datasets = source.discover().await.expect("discover");
    assert_eq!(datasets.len(), 2);

    let mut total = 0;
    for d in &datasets {
        let mut config = S3SourceConfig::new(TEST_BUCKET);
        config.prefix = d.config_patch["prefix"].as_str().map(str::to_string);
        config.include = d.config_patch["include"].as_str().map(str::to_string);
        let row = build_source(&endpoint, config).await;
        let records = collect_all(&row, 100).await;
        let want = if d.name == "raw/a.json" { 2 } else { 3 };
        assert_eq!(records.len(), want, "dataset {}", d.name);
        total += records.len();
    }
    assert_eq!(total, 5, "every record is read by exactly one row");
}

// ---------------------------------------------------------------------------
// #619 — `concurrency` on the streaming path.
//
// Before this, `buffer_unordered(concurrency)` appeared only in the eager
// `fetch_with_context` batch path; `stream_pages` — what every real run
// drives — read objects strictly one at a time, so the knob was documented
// but inert. These tests pin both halves of the fix: that the reads actually
// overlap, and that overlapping them changed nothing an operator can observe
// (order, contents, and which object an error is blamed on).
// ---------------------------------------------------------------------------

/// Collect every record a source streams, flattened in page order.
async fn collect_all(source: &S3Source, batch_size: usize) -> Vec<serde_json::Value> {
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, batch_size);
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        out.extend(page.expect("page ok").records);
    }
    out
}

/// `n` single-record objects, one record per object, ids ascending with the
/// (zero-padded, so lexicographic = numeric) listing order.
fn one_record_objects(n: i64) -> Vec<(String, String)> {
    (1..=n)
        .map(|i| (format!("part-{i:04}.jsonl"), format!("{{\"id\":{i}}}\n")))
        .collect()
}

/// A TCP proxy that records the high-water mark of *simultaneously open*
/// connections passing through it.
///
/// Overlap was originally asserted by wall clock — concurrent must beat
/// serial by 2x — and that was the wrong instrument: on a CI runner the
/// per-request latency this fix hides is small next to the fixed decode cost,
/// so a genuinely-overlapping read only reached ~1.6x and the test failed on
/// working code. How *fast* the overlap makes a run is a property of the
/// machine; *that* the reads overlap is a property of the source, and this
/// measures exactly that: HTTP/1.1 cannot multiplex, so N requests in flight
/// need N sockets.
struct CountingProxy {
    /// `http://127.0.0.1:<port>` to point the source at.
    endpoint: String,
    peak: Arc<AtomicUsize>,
}

impl CountingProxy {
    async fn start(upstream: &str) -> Self {
        let target = upstream.trim_start_matches("http://").to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        let peak = Arc::new(AtomicUsize::new(0));
        let live = Arc::new(AtomicUsize::new(0));

        let (peak_task, live_task) = (peak.clone(), live.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    return;
                };
                let now = live_task.fetch_add(1, Ordering::SeqCst) + 1;
                peak_task.fetch_max(now, Ordering::SeqCst);
                let (live_conn, target) = (live_task.clone(), target.clone());
                tokio::spawn(async move {
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                    live_conn.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        Self {
            endpoint: format!("http://127.0.0.1:{port}"),
            peak,
        }
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_overlaps_object_reads() {
    // The regression this file exists to catch: before #619 the streaming path
    // read objects strictly one at a time, so `concurrency` was accepted and
    // ignored. Measured by how many connections are open at once rather than
    // by elapsed time — see `CountingProxy` for why.
    let (_container, endpoint) = start_minio().await;
    seed_bucket(&endpoint, &one_record_objects(60)).await;

    let serial_proxy = CountingProxy::start(&endpoint).await;
    let serial = build_source(
        &serial_proxy.endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1000)
            .concurrency(1),
    )
    .await;
    let serial_records = collect_all(&serial, 1000).await;

    let concurrent_proxy = CountingProxy::start(&endpoint).await;
    let concurrent = build_source(
        &concurrent_proxy.endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1000)
            .concurrency(15),
    )
    .await;
    let concurrent_records = collect_all(&concurrent, 1000).await;

    assert_eq!(serial_records.len(), 60);
    assert_eq!(
        serial_records, concurrent_records,
        "concurrency must not change what the source yields, only how fast"
    );

    // The proxy notices a closed connection only after its copy loop ends, so
    // a client that drops a pooled socket and immediately opens the next one
    // can briefly count as two. A serial reader therefore peaks at one or two;
    // an overlapping one at well above that.
    let (serial_peak, concurrent_peak) = (serial_proxy.peak(), concurrent_proxy.peak());
    assert!(
        serial_peak <= 2,
        "concurrency = 1 must not overlap reads (peak {serial_peak} connections)"
    );
    assert!(
        concurrent_peak >= 4 && concurrent_peak > serial_peak,
        "reading 60 objects with concurrency=15 peaked at {concurrent_peak} open \
         connections (serial: {serial_peak}) — the reads are not overlapping, \
         which is exactly the #619 defect: the knob is accepted and ignored"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_preserves_listing_order_under_concurrency() {
    // `buffered` (ordered) rather than `buffer_unordered` is a deliberate
    // choice: pages must arrive in listing order so a downstream sink writes
    // the same file sequence it would have serially.
    let (_container, endpoint) = start_minio().await;
    seed_bucket(&endpoint, &one_record_objects(20)).await;

    let source = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1000)
            .concurrency(8),
    )
    .await;

    let ids: Vec<i64> = collect_all(&source, 1000)
        .await
        .iter()
        .map(|r| r["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(
        ids,
        (1..=20).collect::<Vec<i64>>(),
        "records must stay in listing order; an unordered prefetch would \
         interleave objects by completion time"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_concurrency_zero_reads_serially_rather_than_stalling() {
    // A `buffered(0)` stream yields nothing forever, so a config of `0` has to
    // be clamped. Asserting it here keeps the clamp from being refactored away
    // into a silent hang.
    let (_container, endpoint) = start_minio().await;
    seed_bucket(&endpoint, &one_record_objects(5)).await;

    let source = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1000)
            .concurrency(0),
    )
    .await;

    let records = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        collect_all(&source, 1000),
    )
    .await
    .expect("concurrency = 0 must read serially, not hang");
    assert_eq!(records.len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_blames_the_failing_object_even_when_prefetched() {
    // With a look-ahead, several objects are in flight when one fails. The
    // error must still name the offending key — otherwise concurrency makes
    // diagnostics worse than the serial path it replaced.
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("a-ok.jsonl".to_string(), jsonl_body(1, 3)),
            ("b-bad.jsonl".to_string(), "not json at all\n".to_string()),
            ("c-ok.jsonl".to_string(), jsonl_body(4, 6)),
        ],
    )
    .await;

    let source = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1000)
            .concurrency(8),
    )
    .await;

    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);
    let mut err = None;
    while let Some(page) = pages.next().await {
        if let Err(e) = page {
            err = Some(e);
            break;
        }
    }
    let err = err.expect("the malformed object must fail the stream");
    assert!(
        err.to_string().contains("b-bad.jsonl"),
        "the failure must name the object it came from: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_json_array_objects_read_concurrently_and_stay_ordered() {
    // The whole-object format: unlike JSONL, `concurrency` bodies really are
    // resident at once here, which is the memory bound the knob advertises.
    let (_container, endpoint) = start_minio().await;
    let objects: Vec<(String, String)> = (0..12)
        .map(|i| {
            let base = i * 10;
            let body: Vec<String> = (1..=10)
                .map(|j| format!("{{\"id\":{}}}", base + j))
                .collect();
            (format!("arr-{i:04}.json"), format!("[{}]", body.join(",")))
        })
        .collect();
    seed_bucket(&endpoint, &objects).await;

    let source = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .file_format(S3FileFormat::JsonArray)
            .with_batch_size(DEFAULT_BATCH_SIZE)
            .concurrency(6),
    )
    .await;

    let ids: Vec<i64> = collect_all(&source, DEFAULT_BATCH_SIZE)
        .await
        .iter()
        .map(|r| r["id"].as_i64().expect("id"))
        .collect();
    assert_eq!(ids, (1..=120).collect::<Vec<i64>>());
}

/// #789 FILE-06: a sink's scratch files and an uncommitted overwrite's swap
/// area under the prefix are not data.
#[tokio::test(flavor = "multi_thread")]
async fn a_sinks_unfinished_output_is_not_listed() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("o/a.jsonl".to_string(), jsonl_body(1, 1)),
            ("o/a.jsonl.faucet-tmp".to_string(), jsonl_body(2, 2)),
            (
                "o/.faucet-overwrite-a.jsonl/a.jsonl".to_string(),
                jsonl_body(3, 3),
            ),
            (
                "o/.faucet-overwrite-a.jsonl/.faucet-swap".to_string(),
                String::new(),
            ),
        ],
    )
    .await;
    let source = build_source(&endpoint, S3SourceConfig::new(TEST_BUCKET).prefix("o/")).await;
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["id"], 1);
    let datasets = source.discover().await.unwrap();
    assert!(
        datasets.iter().all(|d| !d.name.contains("faucet")),
        "{:?}",
        datasets.iter().map(|d| &d.name).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn markers_are_skipped_and_whole_objects_are_capped() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("out/rows.json".to_string(), r#"[{"id":1}]"#.to_string()),
            ("out/_SUCCESS".to_string(), String::new()),
            ("out/.rows.json.crc".to_string(), "crc".to_string()),
            ("out/dir/".to_string(), String::new()),
        ],
    )
    .await;
    let config = || {
        S3SourceConfig::new(TEST_BUCKET)
            .prefix("out/")
            .file_format(S3FileFormat::JsonArray)
    };
    let source = build_source(&endpoint, config()).await;
    assert_eq!(
        collect_all(&source, 0).await,
        vec![serde_json::json!({"id": 1})]
    );
    let mut only_success = config();
    only_success.include = Some("out/_*".into());
    let source = build_source(&endpoint, only_success).await;
    assert!(
        source.fetch_with_context(&HashMap::new()).await.is_err(),
        "an include glob reads exactly what it names — here the empty marker"
    );
    let mut capped = config();
    capped.max_object_bytes = 4;
    let err = build_source(&endpoint, capped)
        .await
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("max_object_bytes"), "{err}");
    let mut bad = config();
    bad.include = Some("[".into());
    bad.endpoint_url = Some(endpoint.clone());
    assert!(S3Source::new(bad).await.is_err());
}

/// An object deleted between the listing and its read fails the stream with
/// the key, rather than being skipped.
#[tokio::test(flavor = "multi_thread")]
async fn an_object_deleted_after_the_listing_fails_with_its_key() {
    let (_container, endpoint) = start_minio().await;
    seed_bucket(
        &endpoint,
        &[
            ("a.jsonl".to_string(), jsonl_body(1, 3)),
            ("b.jsonl".to_string(), jsonl_body(4, 6)),
        ],
    )
    .await;
    let source = build_source(
        &endpoint,
        S3SourceConfig::new(TEST_BUCKET)
            .with_batch_size(1)
            .concurrency(1),
    )
    .await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1);
    let first = pages.next().await.expect("a page").expect("a.jsonl reads");
    assert_eq!(first.records.len(), 1);
    build_admin_client(&endpoint)
        .await
        .delete_object()
        .bucket(TEST_BUCKET)
        .key("b.jsonl")
        .send()
        .await
        .expect("delete");
    let mut err = None;
    while let Some(page) = pages.next().await {
        if let Err(e) = page {
            err = Some(e);
            break;
        }
    }
    let err = err
        .expect("the deleted object fails the stream")
        .to_string();
    assert!(err.contains("b.jsonl"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_checksum_reads_a_multipart_object_with_a_composite_checksum() {
    use aws_sdk_s3::types::{
        ChecksumAlgorithm, ChecksumMode, CompletedMultipartUpload, CompletedPart,
    };
    let (_container, endpoint) = start_minio().await;
    seed_bucket(&endpoint, &[]).await;
    let client = build_admin_client(&endpoint).await;

    // Two parts: the first at the 5 MiB minimum, each a run of JSON lines.
    let line = "{\"id\":1}\n";
    let part1 = line.repeat(5 * 1024 * 1024 / line.len() + 1);
    let part2 = line.repeat(10);
    let key = "multi/data.jsonl";
    let upload = client
        .create_multipart_upload()
        .bucket(TEST_BUCKET)
        .key(key)
        .checksum_algorithm(ChecksumAlgorithm::Crc32)
        .send()
        .await
        .expect("create multipart upload");
    let id = upload.upload_id().expect("upload id").to_string();
    let mut parts = Vec::new();
    for (n, body) in [(1, &part1), (2, &part2)] {
        let out = client
            .upload_part()
            .bucket(TEST_BUCKET)
            .key(key)
            .upload_id(&id)
            .part_number(n)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .body(ByteStream::from(body.clone().into_bytes()))
            .send()
            .await
            .expect("upload part");
        parts.push(
            CompletedPart::builder()
                .part_number(n)
                .set_e_tag(out.e_tag().map(str::to_string))
                .set_checksum_crc32(out.checksum_crc32().map(str::to_string))
                .build(),
        );
    }
    client
        .complete_multipart_upload()
        .bucket(TEST_BUCKET)
        .key(key)
        .upload_id(&id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .expect("complete multipart upload");

    // The store advertises a checksum of part checksums, not of the body.
    let head = client
        .get_object()
        .bucket(TEST_BUCKET)
        .key(key)
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .expect("get object");
    let advertised = head.checksum_crc32().unwrap_or_default().to_string();
    let composite = advertised.contains('-')
        || matches!(
            head.checksum_type(),
            Some(aws_sdk_s3::types::ChecksumType::Composite)
        );
    assert!(
        composite,
        "expected a composite checksum, got {advertised:?}"
    );
    drop(head);

    let mut config = S3SourceConfig::new(TEST_BUCKET).prefix("multi/");
    config.verify_checksum = true;
    let source = build_source(&endpoint, config).await;
    let records = collect_all(&source, 100_000).await;
    assert_eq!(records.len(), part1.lines().count() + part2.lines().count());
}

struct ListPage<'a> {
    request_token: Option<&'a str>,
    truncated: bool,
    next_token: Option<&'a str>,
    keys: &'a [&'a str],
}

async fn scripted_object_server(
    pages: &[ListPage<'_>],
    objects: &[(&str, Vec<u8>)],
) -> (String, Arc<Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let objects: Arc<HashMap<String, Vec<u8>>> = Arc::new(
        objects
            .iter()
            .map(|(key, body)| (format!("/{TEST_BUCKET}/{key}"), body.clone()))
            .collect(),
    );
    let listings: Arc<HashMap<Option<String>, Vec<u8>>> = Arc::new(
        pages
            .iter()
            .map(|page| {
                let contents: String = page
                    .keys
                    .iter()
                    .map(|key| {
                        let size = objects
                            .get(&format!("/{TEST_BUCKET}/{key}"))
                            .map_or(0, Vec::len);
                        format!("<Contents><Key>{key}</Key><Size>{size}</Size></Contents>")
                    })
                    .collect();
                let token = page.next_token.map_or_else(String::new, |token| {
                    format!("<NextContinuationToken>{token}</NextContinuationToken>")
                });
                let listing = format!(
                    r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
               <Name>{TEST_BUCKET}</Name><KeyCount>{}</KeyCount>
               <IsTruncated>{}</IsTruncated>{token}{contents}</ListBucketResult>"#,
                    page.keys.len(),
                    page.truncated,
                );
                (page.request_token.map(str::to_owned), listing.into_bytes())
            })
            .collect(),
    );
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let objects = objects.clone();
            let listings = listings.clone();
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&request);
                let target = head.split_whitespace().nth(1).expect("request target");
                seen.lock().unwrap().push(target.to_string());
                let (content_type, body) = if target.contains("list-type=2") {
                    let token = list_request_token(target);
                    ("application/xml", listings.get(&token.map(str::to_owned)))
                } else {
                    let path = target.split('?').next().unwrap();
                    ("application/octet-stream", objects.get(path))
                };
                let (status, payload) = match body {
                    Some(payload) => ("200 OK", payload.as_slice()),
                    None => ("404 Not Found", &[][..]),
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
                     ETag: \"00000000000000000000000000000000\"\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                if socket.write_all(response.as_bytes()).await.is_ok() {
                    let _ = socket.write_all(payload).await;
                }
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), requests)
}

fn list_request_token(target: &str) -> Option<&str> {
    target
        .split_once('?')?
        .1
        .split('&')
        .find_map(|pair| pair.strip_prefix("continuation-token="))
}

async fn jsonl_server(keys: &[&str], body: String) -> (String, Arc<Mutex<Vec<String>>>) {
    let objects: Vec<_> = keys
        .iter()
        .map(|&key| (key, body.as_bytes().to_vec()))
        .collect();
    scripted_object_server(
        &[ListPage {
            request_token: None,
            truncated: false,
            next_token: None,
            keys,
        }],
        &objects,
    )
    .await
}

fn scripted_source_config(endpoint: String) -> S3SourceConfig {
    S3SourceConfig::new(TEST_BUCKET)
        .endpoint_url(endpoint)
        .region(REGION.to_string())
        .credentials(faucet_source_s3::S3Credentials::Anonymous)
        .prefix("data/")
}

#[tokio::test]
async fn s3_listing_refuses_missing_repeated_and_stalled_continuations() {
    let ctx = HashMap::new();
    for (tokens, expected) in [
        (&[None][..], "no continuation token"),
        (&[Some("")][..], "no continuation token"),
        (&[Some("a"), Some("a")][..], "continuation token repeated"),
        (
            &[Some("a"), Some("b"), Some("a")][..],
            "continuation token repeated",
        ),
        (&[Some("a"), Some("b")][..], "no new object keys"),
    ] {
        let pages: Vec<_> = tokens
            .iter()
            .enumerate()
            .map(|(i, &next_token)| ListPage {
                request_token: i.checked_sub(1).and_then(|prev| tokens[prev]),
                truncated: true,
                next_token,
                keys: if i == 0 || expected == "no new object keys" {
                    &["data/a.jsonl"]
                } else {
                    &["data/b.jsonl"]
                },
            })
            .collect();
        let (endpoint, requests) = scripted_object_server(&pages, &[]).await;
        let source = S3Source::new(scripted_source_config(endpoint))
            .await
            .unwrap();
        let mut rows = source.stream_pages(&ctx, 0);
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), rows.next())
            .await
            .unwrap()
            .unwrap()
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains(TEST_BUCKET) && error.contains(expected),
            "{error}"
        );
        assert!(rows.next().await.is_none());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), tokens.len());
        for (target, page) in requests.iter().zip(pages) {
            assert!(target.contains("list-type=2"), "{target}");
            assert_eq!(list_request_token(target), page.request_token);
        }
    }
}

#[tokio::test]
async fn s3_listing_advances_through_filtered_pages() {
    let (endpoint, requests) = scripted_object_server(
        &[
            ListPage {
                request_token: None,
                truncated: true,
                next_token: Some("a"),
                keys: &["data/a.jsonl"],
            },
            ListPage {
                request_token: Some("a"),
                truncated: true,
                next_token: Some("b"),
                keys: &["data/_SUCCESS"],
            },
            ListPage {
                request_token: Some("b"),
                truncated: false,
                next_token: None,
                keys: &["data/z.jsonl"],
            },
        ],
        &[
            ("data/a.jsonl", jsonl_body(1, 1).into_bytes()),
            ("data/z.jsonl", jsonl_body(2, 2).into_bytes()),
        ],
    )
    .await;
    let source = S3Source::new(scripted_source_config(endpoint).concurrency(2))
        .await
        .unwrap();
    assert_eq!(
        collect_all(&source, 1).await,
        vec![serde_json::json!({"id": 1}), serde_json::json!({"id": 2})]
    );
    let requests = requests.lock().unwrap();
    let tokens: Vec<_> = requests
        .iter()
        .filter(|target| target.contains("list-type=2"))
        .map(|target| list_request_token(target))
        .collect();
    assert_eq!(tokens, vec![None, Some("a"), Some("b")]);
}

#[tokio::test]
async fn s3_listing_cap_finishes_before_checking_an_unused_token() {
    let (endpoint, requests) = scripted_object_server(
        &[ListPage {
            request_token: None,
            truncated: true,
            next_token: None,
            keys: &["data/_SUCCESS", "data/a.jsonl", "data/b.jsonl"],
        }],
        &[("data/a.jsonl", jsonl_body(1, 1).into_bytes())],
    )
    .await;
    let source = S3Source::new(scripted_source_config(endpoint).max_objects(1))
        .await
        .unwrap();
    assert_eq!(
        source.fetch_all().await.unwrap(),
        vec![serde_json::json!({"id": 1})]
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].contains("list-type=2"));
    let path = requests[1].split('?').next().unwrap();
    assert_eq!(path, format!("/{TEST_BUCKET}/data/a.jsonl"));
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_object_cap_limits_listing_and_reads() {
    let (endpoint, requests) = jsonl_server(
        &["data/_SUCCESS", "data/a.jsonl", "data/b.jsonl"],
        jsonl_body(1, 1),
    )
    .await;
    let config = S3SourceConfig::new(TEST_BUCKET)
        .endpoint_url(endpoint)
        .region(REGION.to_string())
        .credentials(faucet_source_s3::S3Credentials::Anonymous)
        .prefix("data/")
        .max_objects(0);

    let source = S3Source::new(config.clone()).await.unwrap();
    assert!(source.fetch_all().await.unwrap().is_empty());
    assert!(collect_all(&source, 1).await.is_empty());
    #[cfg(feature = "arrow")]
    {
        let parquet = S3Source::new(config.clone().file_format(S3FileFormat::Parquet))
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
    assert!(requests.lock().unwrap().is_empty());

    let source = S3Source::new(config.max_objects(1)).await.unwrap();
    assert_eq!(
        source.fetch_all().await.unwrap(),
        vec![serde_json::json!({"id": 1})]
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(requests[0].contains("list-type=2"), "{requests:?}");
    let path = requests[1].split('?').next().unwrap();
    assert_eq!(path, format!("/{TEST_BUCKET}/data/a.jsonl"));
}

/// Under `verify_checksum` a JSON Lines object is verified before any of its
/// records is emitted: a mismatch fails the read with no page delivered.
#[tokio::test(flavor = "multi_thread")]
async fn verify_checksum_emits_no_json_lines_record_from_a_mismatched_object() {
    let (endpoint, _) = jsonl_server(&["rows.jsonl"], jsonl_body(1, 5)).await;
    let config = S3SourceConfig::new(TEST_BUCKET)
        .file_format(S3FileFormat::JsonLines)
        .with_batch_size(2)
        .verify_checksum(true);
    let source = build_source(&endpoint, config).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);
    let first = pages.next().await.expect("the stream yields an outcome");
    let err = match first {
        Ok(page) => panic!("a page was emitted before verification: {:?}", page.records),
        Err(e) => e.to_string(),
    };
    assert!(
        err.to_lowercase().contains("checksum") || err.contains("md5"),
        "{err}"
    );

    // Without `verify_checksum` the same object streams normally.
    let config = S3SourceConfig::new(TEST_BUCKET)
        .file_format(S3FileFormat::JsonLines)
        .with_batch_size(2);
    let source = build_source(&endpoint, config).await;
    let records = collect_all(&source, 2).await;
    assert_eq!(records.len(), 5);
}

/// A streamed JSON Lines object is bounded per line, not as a whole: short
/// lines read past the cap, a newline-free object fails instead of being
/// buffered whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_newline_free_jsonl_object_fails_at_max_object_bytes() {
    let (_container, endpoint) = start_minio().await;
    let long = format!(
        "[{}]",
        (0..200)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    seed_bucket(
        &endpoint,
        &[
            ("ln/short.jsonl".to_string(), jsonl_body(1, 50)),
            ("ln2/long.jsonl".to_string(), long),
        ],
    )
    .await;
    let config = |prefix: &str| {
        let mut c = S3SourceConfig::new(TEST_BUCKET).prefix(prefix);
        c.max_object_bytes = 64;
        c
    };
    let short = build_source(&endpoint, config("ln/")).await;
    let ctx: HashMap<String, serde_json::Value> = HashMap::new();
    let mut pages = short.stream_pages(&ctx, 0);
    let mut total = 0;
    while let Some(page) = pages.next().await {
        total += page.expect("short lines read").records.len();
    }
    assert_eq!(total, 50);
    let long = build_source(&endpoint, config("ln2/")).await;
    let mut pages = long.stream_pages(&ctx, 0);
    let err = loop {
        match pages.next().await {
            Some(Err(e)) => break e,
            Some(Ok(_)) => continue,
            None => panic!("a newline-free object must fail the streamed read"),
        }
    };
    assert!(err.to_string().contains("max_object_bytes"), "{err}");
}

#[cfg(any(
    feature = "file-format-csv",
    feature = "file-format-xml",
    feature = "file-format-excel"
))]
fn format_fixture_records() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({"id": "1", "name": "ada"}),
        serde_json::json!({"id": "2", "name": "grace"}),
    ]
}

#[cfg(any(
    feature = "file-format-csv",
    feature = "file-format-xml",
    feature = "file-format-excel"
))]
async fn format_fixture_endpoint(key: &str, body: Vec<u8>) -> String {
    scripted_object_server(
        &[ListPage {
            request_token: None,
            truncated: false,
            next_token: None,
            keys: &[key],
        }],
        &[(key, body)],
    )
    .await
    .0
}

#[cfg(any(
    feature = "file-format-csv",
    feature = "file-format-xml",
    feature = "file-format-excel"
))]
async fn assert_buffered_and_streamed_format(config: S3SourceConfig) {
    let source = S3Source::new(config).await.unwrap();
    let expected = format_fixture_records();
    assert_eq!(source.fetch_all().await.unwrap(), expected);
    assert_eq!(collect_all(&source, 1).await, expected);
}

#[cfg(any(feature = "file-format-csv", feature = "file-format-excel"))]
async fn assert_buffered_and_streamed_format_error(config: S3SourceConfig, message: &str) {
    let source = S3Source::new(config).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    let buffered_error = source.fetch_all().await.unwrap_err().to_string();
    let streamed_error = pages.next().await.unwrap().err().unwrap().to_string();
    assert_eq!(buffered_error, streamed_error);
    assert!(buffered_error.contains(message), "{buffered_error}");
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn buffered_csv_read_matches_rows() {
    let endpoint =
        format_fixture_endpoint("data/rows.csv", b"id;name\n1;ada\n2;grace\n".to_vec()).await;
    let mut config = scripted_source_config(endpoint).file_format(S3FileFormat::Csv);
    config.csv.delimiter = ";".into();
    assert_buffered_and_streamed_format(config.clone()).await;
    config.max_object_bytes = 8;
    assert_buffered_and_streamed_format_error(config, "max_object_bytes").await;
}

#[cfg(feature = "file-format-xml")]
#[tokio::test]
async fn buffered_xml_read_matches_rows() {
    let endpoint = format_fixture_endpoint(
        "data/rows.xml",
        b"<rows><person><id>1</id><name>ada</name></person><person><id>2</id><name>grace</name></person></rows>".to_vec(),
    )
    .await;
    let mut config = scripted_source_config(endpoint).file_format(S3FileFormat::Xml);
    config.xml.record_element = "person".into();
    assert_buffered_and_streamed_format(config).await;
}

#[cfg(feature = "file-format-excel")]
#[tokio::test]
async fn buffered_xlsx_read_matches_rows() {
    use faucet_core::file_format::{FileFormat, FormatOptions, encode};

    let bytes = encode(
        &format_fixture_records(),
        FileFormat::Xlsx,
        &FormatOptions::default(),
    )
    .unwrap();
    let endpoint = format_fixture_endpoint("data/rows.xlsx", bytes).await;
    assert_buffered_and_streamed_format(
        scripted_source_config(endpoint).file_format(S3FileFormat::Xlsx),
    )
    .await;

    let endpoint = format_fixture_endpoint("data/bad.xlsx", b"invalid workbook".to_vec()).await;
    assert_buffered_and_streamed_format_error(
        scripted_source_config(endpoint).file_format(S3FileFormat::Xlsx),
        "S3 'data/bad.xlsx'",
    )
    .await;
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

#[cfg(feature = "file-format-orc")]
#[tokio::test]
async fn orc_decoded_budget_checks_remote_arrow_batches() {
    const ORC: &[u8] = include_bytes!("../../../core/tests/fixtures/orc/people.orc");
    let (endpoint, _) = scripted_object_server(
        &[ListPage {
            request_token: None,
            truncated: false,
            next_token: None,
            keys: &["data/a.orc"],
        }],
        &[("data/a.orc", ORC.to_vec())],
    )
    .await;
    let mut cfg = scripted_source_config(endpoint)
        .file_format(S3FileFormat::Orc)
        .with_batch_size(1);
    cfg.orc.columns = Some(vec!["id".into()]);
    cfg.max_decoded_bytes = Some(7);
    let ctx = HashMap::new();
    let source = S3Source::new(cfg.clone()).await.unwrap();
    let mut pages = source.stream_batches(&ctx, 1);
    let err = pages.next().await.unwrap().unwrap_err().to_string();
    assert!(
        err.contains("data/a.orc") && err.contains("max_decoded_bytes"),
        "{err}"
    );
    assert!(pages.next().await.is_none());

    cfg.max_decoded_bytes = Some(8);
    let source = S3Source::new(cfg).await.unwrap();
    let mut pages = source.stream_batches(&ctx, 1);
    for _ in 0..3 {
        assert_eq!(pages.next().await.unwrap().unwrap().num_rows(), 1);
    }
    assert!(pages.next().await.is_none());
}

#[cfg(feature = "file-format-orc")]
#[tokio::test]
async fn orc_remote_rows_keep_cross_object_page_boundaries_and_eager_limits() {
    const ORC: &[u8] = include_bytes!("../../../core/tests/fixtures/orc/people.orc");
    let (endpoint, _) = scripted_object_server(
        &[ListPage {
            request_token: None,
            truncated: false,
            next_token: None,
            keys: &["data/a.orc", "data/b.orc"],
        }],
        &[("data/a.orc", ORC.to_vec()), ("data/b.orc", ORC.to_vec())],
    )
    .await;
    let mut cfg = scripted_source_config(endpoint)
        .file_format(S3FileFormat::Orc)
        .with_batch_size(2);
    cfg.orc.columns = Some(vec!["id".into()]);
    let row = serde_json::json!({"id": 1});
    cfg.max_decoded_bytes = Some(2 * faucet_core::file_format::budget::decoded_size(&row));
    let source = S3Source::new(cfg.clone()).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    for ids in [[1, 2], [3, 1], [2, 3]] {
        let page = pages.next().await.unwrap().unwrap();
        assert_eq!(page.records, ids.map(|id| serde_json::json!({"id": id})));
        assert!(page.bookmark.is_none());
    }
    assert!(pages.next().await.is_none());
    assert!(
        source
            .fetch_all()
            .await
            .unwrap_err()
            .to_string()
            .contains("max_decoded_bytes")
    );

    let mut crossing = cfg.clone().with_batch_size(4);
    crossing.max_decoded_bytes = Some(3 * faucet_core::file_format::budget::decoded_size(&row));
    let crossing = S3Source::new(crossing).await.unwrap();
    assert_eq!(crossing.fetch_all().await.unwrap().len(), 6);
    let mut pages = crossing.stream_pages(&ctx, 0);
    let err = pages.next().await.unwrap().err().unwrap().to_string();
    assert!(
        err.contains("a container row page") && err.contains("max_decoded_bytes"),
        "{err}"
    );
    assert!(pages.next().await.is_none());

    let source = S3Source::new(cfg.with_batch_size(0)).await.unwrap();
    let mut pages = source.stream_pages(&ctx, 2);
    let err = pages.next().await.unwrap().err().unwrap().to_string();
    assert!(err.contains("max_decoded_bytes"), "{err}");
    assert!(pages.next().await.is_none());
}

#[cfg(all(feature = "file-format-avro", feature = "arrow"))]
#[tokio::test]
async fn invalid_avro_arrow_schema_fails_before_listing() {
    let (endpoint, requests) = scripted_object_server(&[], &[]).await;
    let mut cfg = scripted_source_config(endpoint).file_format(S3FileFormat::Avro);
    cfg.avro.schema = Some(serde_json::json!({"type": "record", "name": "Invalid", "fields": 42}));
    let source = S3Source::new(cfg).await.unwrap();
    let context = HashMap::new();
    let mut pages = source.stream_batches(&context, 1);
    let err = pages.next().await.unwrap().unwrap_err();
    assert!(
        matches!(&err, faucet_core::FaucetError::Config(message) if message.contains("avro.schema")),
        "{err}"
    );
    assert!(pages.next().await.is_none());
    assert!(requests.lock().unwrap().is_empty());
}
