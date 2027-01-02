//! Integration tests for `faucet-source-azure-blob` against an auto-started
//! Azurite emulator (via `testcontainers-modules`).
//!
//! These boot a real Azurite container, create a blob container, seed objects
//! through the same `object_store` Azure client the connector uses, then drive
//! the connector's real read path (`fetch_all` + `stream_pages`) and assert the
//! decoded records. They are **not** `#[ignore]`d and **not** env-gated — CI's
//! `--all-features` test/coverage jobs run them with Docker present, which is
//! what exercises the object-listing / download / decode / batching lines in
//! `src/stream.rs`.
//!
//! Container creation goes through `faucet_common_azure::testing` (`object_store` cannot create a
//! container); every other blob operation goes through `object_store` so the
//! seed path mirrors the connector's own client.

#![cfg(not(target_os = "windows"))]

use std::collections::HashMap;
use std::sync::Arc;

use faucet_core::Source;
use faucet_source_azure_blob::{
    AzureBlobSource, AzureBlobSourceConfig, AzureCredentials, AzureFileFormat,
};
use futures::StreamExt;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde_json::{Value, json};
use testcontainers_modules::azurite::{Azurite, BLOB_PORT};
use testcontainers_modules::testcontainers::ContainerAsync;

/// Well-known Azurite dev account + key (`devstoreaccount1`).
const AZURITE_ACCOUNT: &str = "devstoreaccount1";
const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const CONTAINER: &str = "faucet-test";

// Azurite is lightweight, but `cargo test` runs a binary's tests concurrently;
// serialize so at most one emulator container runs at a time (steadier on CI).
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Start Azurite and return the container handle plus its mapped blob port. The
/// handle must be held for the duration of the test to keep the container up.
async fn start_azurite() -> (ContainerAsync<Azurite>, u16) {
    let container = faucet_conformance::containers::start(|| {
        // In-memory storage: a nearly full runner disk must not fail the emulator.
        testcontainers::ImageExt::with_cmd(
            Azurite::default(),
            [
                "azurite",
                "--blobHost",
                "0.0.0.0",
                "--queueHost",
                "0.0.0.0",
                "--tableHost",
                "0.0.0.0",
                "--inMemoryPersistence",
            ],
        )
    })
    .await;
    let port = container
        .get_host_port_ipv4(BLOB_PORT)
        .await
        .expect("azurite blob host port");
    (container, port)
}

/// The blob endpoint object_store / the connector point at for `devstoreaccount1`.
fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}")
}

/// Create the destination blob container (`object_store` has no
/// container-management API). Uses the emulator credentials, so it targets
/// the same `devstoreaccount1` container the connector reads.
async fn create_container(port: u16) {
    faucet_common_azure::testing::create_container(
        &format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}"),
        AZURITE_ACCOUNT,
        AZURITE_KEY,
        CONTAINER,
    )
    .await
    .expect("create azurite blob container");
}

/// Build an `object_store` Azure client (the same client type the connector
/// uses) for seeding blobs into the running Azurite container.
fn seed_store(port: u16) -> Arc<dyn ObjectStore> {
    Arc::new(
        MicrosoftAzureBuilder::new()
            .with_account(AZURITE_ACCOUNT)
            .with_access_key(AZURITE_KEY)
            .with_container_name(CONTAINER)
            .with_endpoint(endpoint(port))
            .with_allow_http(true)
            .build()
            .expect("build seeding object store"),
    )
}

/// Put one object with the given raw bytes.
async fn put_object(store: &Arc<dyn ObjectStore>, key: &str, body: Vec<u8>) {
    store
        .put(&ObjPath::from(key), PutPayload::from(body))
        .await
        .expect("seed object");
}

/// The connector config pointed at the running emulator with an explicit
/// endpoint + shared-key credentials.
fn source_config(port: u16) -> AzureBlobSourceConfig {
    AzureBlobSourceConfig::new(CONTAINER)
        .account(AZURITE_ACCOUNT)
        .auth(AzureCredentials::AccountKey {
            account_key: AZURITE_KEY.into(),
        })
        .endpoint(endpoint(port))
        .allow_http(true)
}

/// Collect all records from a source's streaming path, returning per-page sizes.
async fn drain_pages(source: &AzureBlobSource) -> (Vec<Value>, Vec<usize>) {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);
    let mut records = Vec::new();
    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("stream page ok");
        sizes.push(page.records.len());
        records.extend(page.records);
    }
    (records, sizes)
}

#[tokio::test(flavor = "multi_thread")]
async fn azure_object_cap_limits_listing_and_reads() {
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    let body = b"{\"id\":1}\n";
    let container_path = format!("/{AZURITE_ACCOUNT}/{CONTAINER}");
    let object_path = format!("{container_path}/data/a.jsonl");
    let modified = "Mon, 01 Jan 2024 00:00:00 GMT";
    let blobs: String = ["data/_SUCCESS", "data/a.jsonl", "data/b.jsonl"]
        .into_iter()
        .map(|name| {
            let size = if name.ends_with("_SUCCESS") {
                0
            } else {
                body.len()
            };
            format!(
                "<Blob><Name>{name}</Name><Properties><Last-Modified>{modified}</Last-Modified>\
                 <Etag>0x8D1</Etag><Content-Length>{size}</Content-Length>\
                 <Content-Type>application/x-ndjson</Content-Type><BlobType>BlockBlob</BlobType>\
                 </Properties></Blob>"
            )
        })
        .collect();
    let listing = format!(
        r#"<EnumerationResults ContainerName="{CONTAINER}"><Prefix>data/</Prefix>
           <Blobs>{blobs}</Blobs><NextMarker /></EnumerationResults>"#
    );
    Mock::given(method("GET"))
        .and(path(container_path.as_str()))
        .and(query_param("comp", "list"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(listing, "application/xml"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(object_path.as_str()))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Last-Modified", modified)
                .insert_header("ETag", "0x8D1")
                .insert_header("x-ms-blob-type", "BlockBlob")
                .set_body_bytes(body.to_vec()),
        )
        .mount(&server)
        .await;

    let config = source_config(server.address().port());
    let prefix = config.clone().prefix("data/");
    let explicit = config.object_keys(vec!["data/a.jsonl".into(), "data/b.jsonl".into()]);
    for config in [&prefix, &explicit] {
        let zero = config.clone().max_objects(0);
        let source = AzureBlobSource::new(zero.clone()).await.unwrap();
        assert!(source.fetch_all().await.unwrap().is_empty());
        assert!(drain_pages(&source).await.0.is_empty());

        #[cfg(feature = "arrow")]
        {
            let parquet = AzureBlobSource::new(zero.file_format(AzureFileFormat::Parquet))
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
    assert!(server.received_requests().await.unwrap().is_empty());

    let source = AzureBlobSource::new(prefix.max_objects(1)).await.unwrap();
    assert_eq!(source.fetch_all().await.unwrap(), vec![json!({"id": 1})]);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].url.path(), container_path);
    assert_eq!(requests[1].url.path(), object_path);

    let source = AzureBlobSource::new(explicit.max_objects(1)).await.unwrap();
    assert_eq!(source.fetch_all().await.unwrap(), vec![json!({"id": 1})]);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].url.path(), object_path);
}

// ── JSON Lines: fetch_all over a prefix listing of multiple objects ──────────

#[tokio::test(flavor = "multi_thread")]
async fn source_reads_json_lines_via_fetch() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    put_object(
        &store,
        "data/a.jsonl",
        b"{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n".to_vec(),
    )
    .await;
    put_object(&store, "data/b.jsonl", b"{\"id\":4}\n{\"id\":5}\n".to_vec()).await;
    // An object outside the prefix must be excluded by the listing filter.
    put_object(&store, "other/c.jsonl", b"{\"id\":99}\n".to_vec()).await;

    let source = AzureBlobSource::new(source_config(port).prefix("data/"))
        .await
        .expect("source new");

    let records = source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch");

    assert_eq!(
        records.len(),
        5,
        "prefix listing should read both data/ objects"
    );
    assert!(records.iter().all(|r| r.is_object()));
    let mut ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);
}

// ── A prefix that is not a whole directory lists server-side (FILES-M5) ──────

#[tokio::test(flavor = "multi_thread")]
async fn source_lists_a_partial_name_prefix() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);
    put_object(&store, "data/2026-05-01.jsonl", b"{\"id\":1}\n".to_vec()).await;
    put_object(&store, "data/2026-05-02.jsonl", b"{\"id\":2}\n".to_vec()).await;
    put_object(&store, "data/2026-04-30.jsonl", b"{\"id\":3}\n".to_vec()).await;
    put_object(&store, "events-2026-a.jsonl", b"{\"id\":4}\n".to_vec()).await;
    put_object(&store, "other/x.jsonl", b"{\"id\":5}\n".to_vec()).await;
    put_object(&store, "exact.jsonl", b"{\"id\":6}\n".to_vec()).await;
    put_object(&store, "exact.jsonl.bak", b"{\"id\":7}\n".to_vec()).await;

    // A prefix naming one whole blob reads that blob (object_store itself drops
    // a blob whose name equals the prefix), plus anything longer under it.
    for (prefix, want) in [
        ("data/2026-05-", vec![1, 2]),
        ("events-2026", vec![4]),
        ("exact.jsonl", vec![6, 7]),
        ("data/2026-05-01.jsonl", vec![1]),
    ] {
        let source = AzureBlobSource::new(source_config(port).prefix(prefix))
            .await
            .expect("source new");
        let mut ids: Vec<i64> = source
            .fetch_with_context(&HashMap::new())
            .await
            .expect("fetch")
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, want, "prefix {prefix}");
    }
}

// ── JSON Lines: stream_pages splits into batch_size pages ────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn source_streams_json_lines_in_batch_sized_pages() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    put_object(
        &store,
        "page/data.jsonl",
        b"{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n{\"n\":5}\n".to_vec(),
    )
    .await;

    let source = AzureBlobSource::new(source_config(port).prefix("page/").with_batch_size(2))
        .await
        .expect("source new");

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);
    let mut sizes = Vec::new();
    let mut total = 0;
    while let Some(page) = pages.next().await {
        let page = page.expect("stream page ok");
        total += page.records.len();
        sizes.push(page.records.len());
    }
    assert_eq!(total, 5);
    assert_eq!(
        sizes,
        vec![2, 2, 1],
        "batch_size=2 over 5 records → [2,2,1]"
    );
}

// ── JSON array + raw text formats (fetch + stream) ───────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn source_reads_json_array_and_raw_text() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    put_object(&store, "arr/x.json", b"[{\"id\":1},{\"id\":2}]".to_vec()).await;
    put_object(&store, "raw/f.txt", b"hello\nworld".to_vec()).await;

    // JSON array: fetch_all (parse_content) + stream_pages (batch_size=0 → one
    // page per object carrying the whole array).
    let arr_source = AzureBlobSource::new(
        source_config(port)
            .prefix("arr/")
            .file_format(AzureFileFormat::JsonArray)
            .with_batch_size(0),
    )
    .await
    .expect("array source new");

    let fetched = arr_source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch array");
    assert_eq!(fetched.len(), 2);
    assert_eq!(fetched[0]["id"], 1);

    let (streamed, sizes) = drain_pages(&arr_source).await;
    assert_eq!(streamed.len(), 2);
    assert_eq!(
        sizes,
        vec![2],
        "batch_size=0 emits the whole array as one page"
    );

    // Raw text: each object becomes one {key, content} record.
    let raw_source = AzureBlobSource::new(
        source_config(port)
            .prefix("raw/")
            .file_format(AzureFileFormat::RawText),
    )
    .await
    .expect("raw source new");

    let raw = raw_source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch raw");
    assert_eq!(
        raw,
        vec![json!({"key": "raw/f.txt", "content": "hello\nworld"})]
    );

    let (raw_streamed, _sizes) = drain_pages(&raw_source).await;
    assert_eq!(
        raw_streamed,
        vec![json!({"key": "raw/f.txt", "content": "hello\nworld"})]
    );
}

// ── Preflight check succeeds against a reachable, credentialed container ──────

#[tokio::test(flavor = "multi_thread")]
async fn source_check_passes() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;

    let source = AzureBlobSource::new(source_config(port))
        .await
        .expect("source new");

    let ctx = faucet_core::check::CheckContext {
        timeout: std::time::Duration::from_secs(10),
    };
    let report = source.check(&ctx).await.expect("check");
    assert!(
        report
            .probes
            .iter()
            .all(|p| matches!(p.status, faucet_core::check::ProbeStatus::Pass)),
        "expected all probes to pass, got {:?}",
        report.probes
    );
}

// ── Compressed (.gz) object decoding (requires the `compression` feature) ────

#[cfg(feature = "compression")]
#[tokio::test(flavor = "multi_thread")]
async fn source_reads_gzip_object() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    let jsonl = b"{\"id\":10}\n{\"id\":11}\n";
    let gz = faucet_core::compression::compress_buf(jsonl, faucet_core::Compression::Gzip)
        .expect("gzip compress");
    put_object(&store, "gz/c.jsonl.gz", gz).await;

    // Compression::Auto resolves per object key, so `.gz` triggers gunzip.
    let source = AzureBlobSource::new(source_config(port).prefix("gz/"))
        .await
        .expect("source new");

    let records = source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch gzip");
    let mut ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![10, 11]);
}

// ── #619: `concurrency` is real on the streaming path ────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn source_streams_blobs_concurrently_in_listing_order() {
    // `stream_pages` used to read blobs strictly one at a time, so the
    // `concurrency` field was accepted and ignored. The prefetch that fixed
    // that is *ordered*, so records must still arrive in listing order — an
    // unordered look-ahead would interleave blobs by completion time and
    // change the sequence a downstream sink writes.
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    // Zero-padded names so lexicographic listing order is numeric order.
    for i in 1..=12i64 {
        put_object(
            &store,
            &format!("data/part-{i:04}.jsonl"),
            format!("{{\"id\":{i}}}\n").into_bytes(),
        )
        .await;
    }

    let source = AzureBlobSource::new(source_config(port).prefix("data/").concurrency(6))
        .await
        .expect("source new");

    let (records, _sizes) = drain_pages(&source).await;
    let ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(
        ids,
        (1..=12).collect::<Vec<i64>>(),
        "a concurrent read must preserve listing order"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn source_streams_raw_text_concurrently_without_losing_blobs() {
    // The whole-blob path: `concurrency` bodies really are resident at once
    // here, which is the memory bound the knob advertises. One record per
    // blob makes a dropped or duplicated prefetch immediately visible.
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    for i in 1..=10i64 {
        put_object(
            &store,
            &format!("raw/f-{i:04}.txt"),
            format!("body-{i}").into_bytes(),
        )
        .await;
    }

    let source = AzureBlobSource::new(
        source_config(port)
            .prefix("raw/")
            .file_format(AzureFileFormat::RawText)
            .concurrency(5),
    )
    .await
    .expect("source new");

    let (records, _sizes) = drain_pages(&source).await;
    let bodies: Vec<&str> = records
        .iter()
        .map(|r| r["content"].as_str().unwrap())
        .collect();
    assert_eq!(
        bodies,
        (1..=10).map(|i| format!("body-{i}")).collect::<Vec<_>>(),
        "every blob must appear exactly once, in order"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn source_concurrency_zero_reads_serially_rather_than_stalling() {
    // A `buffered(0)` stream yields nothing forever, so a config of `0` has to
    // be clamped. Pinned here so the clamp is never refactored into a hang.
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);
    put_object(&store, "z/a.jsonl", b"{\"id\":1}\n{\"id\":2}\n".to_vec()).await;

    let source = AzureBlobSource::new(source_config(port).prefix("z/").concurrency(0))
        .await
        .expect("source new");

    let (records, _sizes) =
        tokio::time::timeout(std::time::Duration::from_secs(60), drain_pages(&source))
            .await
            .expect("concurrency = 0 must read serially, not hang");
    assert_eq!(records.len(), 2);
}

/// #789 FILE-06: a prefix another faucet sink writes to may hold its scratch
/// files and the swap area of an uncommitted overwrite run; neither is data.
#[tokio::test(flavor = "multi_thread")]
async fn source_skips_a_sinks_unfinished_output() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);
    put_object(&store, "data/a.jsonl", b"{\"id\":1}\n".to_vec()).await;
    put_object(&store, "data/a.jsonl.faucet-tmp", b"{\"id\":2}\n".to_vec()).await;
    put_object(
        &store,
        "data/.faucet-overwrite-a.jsonl/a.jsonl",
        b"{\"id\":3}\n".to_vec(),
    )
    .await;
    put_object(
        &store,
        "data/.faucet-overwrite-a.jsonl/.faucet-swap",
        Vec::new(),
    )
    .await;

    let source = AzureBlobSource::new(source_config(port).prefix("data/"))
        .await
        .expect("source new");
    let records = source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch");
    assert_eq!(records, vec![json!({"id": 1})]);
}

// ── Listing: mid-segment prefixes, special-character names, markers, size cap ─

#[tokio::test(flavor = "multi_thread")]
async fn listing_handles_partial_prefixes_special_names_markers_and_the_size_cap() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);

    store
        .put(
            &ObjPath::parse("ex/part-[1]#a%.jsonl").expect("a raw blob name"),
            PutPayload::from(b"{\"id\":1}\n".to_vec()),
        )
        .await
        .expect("seed object");
    put_object(&store, "ex/part-2.jsonl", b"{\"id\":2}\n".to_vec()).await;
    put_object(&store, "ex/_SUCCESS", Vec::new()).await;
    put_object(&store, "ex/part-3/.part.crc", b"crc".to_vec()).await;
    put_object(&store, "ex/other.jsonl", b"{\"id\":99}\n".to_vec()).await;

    let source = AzureBlobSource::new(source_config(port).prefix("ex/part-"))
        .await
        .expect("source new");
    let mut ids: Vec<i64> = source
        .fetch_with_context(&HashMap::new())
        .await
        .expect("fetch")
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![1, 2],
        "a mid-segment prefix lists its matches only"
    );

    let all = AzureBlobSource::new(source_config(port).prefix("ex/"))
        .await
        .expect("source new");
    let (records, _) = drain_pages(&all).await;
    assert_eq!(
        records.len(),
        3,
        "_SUCCESS and .crc are not data: {records:?}"
    );

    let named =
        AzureBlobSource::new(source_config(port).object_keys(vec!["ex/part-[1]#a%.jsonl".into()]))
            .await
            .expect("source new");
    assert_eq!(drain_pages(&named).await.0, vec![json!({"id": 1})]);

    put_object(&store, "big/rows.json", br#"[{"a":1},{"a":2}]"#.to_vec()).await;
    let mut capped = source_config(port)
        .prefix("big/")
        .file_format(AzureFileFormat::JsonArray);
    capped.max_object_bytes = 4;
    let err = AzureBlobSource::new(capped)
        .await
        .expect("source new")
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("max_object_bytes"), "{err}");

    // A streamed JSON Lines blob is bounded per line, not as a whole: short
    // lines read past the cap, a newline-free blob fails.
    let short: String = (0..50).map(|i| format!("{{\"i\":{i}}}\n")).collect();
    put_object(&store, "ln/short.jsonl", short.into_bytes()).await;
    let long = format!(
        "[{}]",
        (0..200)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    put_object(&store, "ln2/long.jsonl", long.into_bytes()).await;
    let lines = |prefix: &str| {
        let mut c = source_config(port)
            .prefix(prefix)
            .file_format(AzureFileFormat::JsonLines);
        c.max_object_bytes = 64;
        c
    };
    let short = AzureBlobSource::new(lines("ln/"))
        .await
        .expect("source new");
    assert_eq!(drain_pages(&short).await.0.len(), 50);
    let long = AzureBlobSource::new(lines("ln2/"))
        .await
        .expect("source new");
    let ctx = HashMap::new();
    let mut pages = long.stream_pages(&ctx, 0);
    let err = loop {
        match futures::StreamExt::next(&mut pages).await {
            Some(Err(e)) => break e,
            Some(Ok(_)) => continue,
            None => panic!("a newline-free object must fail the streamed read"),
        }
    };
    assert!(err.to_string().contains("max_object_bytes"), "{err}");
}

// ── Missing blobs, a spent call context, and the round-trip recorder ─────────

#[tokio::test(flavor = "multi_thread")]
async fn missing_blobs_spent_contexts_and_recorded_roundtrips() {
    let _serial = SERIAL.lock().await;
    let (_c, port) = start_azurite().await;
    create_container(port).await;
    let store = seed_store(port);
    put_object(&store, "rt/a.jsonl", b"{\"id\":1}\n".to_vec()).await;

    let source = AzureBlobSource::new(source_config(port).prefix("rt/"))
        .await
        .expect("source new");
    faucet_conformance::calls::assert_source_records_roundtrips(&source).await;

    let missing = AzureBlobSource::new(source_config(port).object_keys(vec!["nope.jsonl".into()]))
        .await
        .expect("source new");
    let err = missing.fetch_all().await.unwrap_err().to_string();
    assert!(err.contains("azure get error"), "{err}");

    #[cfg(feature = "arrow")]
    {
        let missing = AzureBlobSource::new(
            source_config(port)
                .object_keys(vec!["nope.parquet".into()])
                .file_format(AzureFileFormat::Parquet),
        )
        .await
        .expect("source new");
        let ctx = HashMap::new();
        let mut batches = missing.stream_batches(&ctx, 100);
        let Some(Err(err)) = batches.next().await else {
            panic!("a missing blob fails");
        };
        let err = err.to_string();
        assert!(err.contains("azure head error"), "{err}");
    }

    // A context cancelled before the probe makes the listing fail, not hang.
    let token = faucet_core::CancellationToken::new();
    token.cancel();
    source.set_call_context(faucet_core::CallContext::new().with_cancel(token));
    let report = source
        .check(&faucet_core::check::CheckContext {
            timeout: std::time::Duration::from_secs(10),
        })
        .await
        .expect("check");
    assert!(
        report
            .probes
            .iter()
            .any(|p| matches!(p.status, faucet_core::check::ProbeStatus::Fail { .. })),
        "{:?}",
        report.probes
    );
}
