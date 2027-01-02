//! Integration tests for `faucet-source-gcs` against `fake-gcs-server`.
//!
//! Requires Docker. Skips automatically when Docker is unavailable.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
#![cfg(not(target_os = "windows"))]

use faucet_core::Source;
use faucet_source_gcs::{GcsCredentials, GcsFileFormat, GcsSource, GcsSourceConfig};
use std::collections::HashMap;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};

/// Spawn `fake-gcs-server` and return `(host_url, bucket_name)`.
/// Returns `None` when Docker is unavailable so tests skip cleanly.
async fn spawn_fake_gcs_inner() -> Option<(ContainerAsync<GenericImage>, String, String)> {
    let container = faucet_conformance::containers::start_or_skip(
        || {
            GenericImage::new("fsouza/fake-gcs-server", "1.56.1")
                .with_exposed_port(4443.tcp())
                .with_wait_for(WaitFor::message_on_stderr("server started at"))
                .with_cmd(vec![
                    "-scheme=http".to_string(),
                    "-public-host=0.0.0.0:4443".to_string(),
                ])
                .with_mount(testcontainers::core::Mount::tmpfs_mount("/storage"))
        },
        &faucet_conformance::containers::StartOptions::default().ready(
            faucet_conformance::containers::ReadyProbe::http(4443, "/storage/v1/b"),
        ),
    )
    .await?;
    let port = container.get_host_port_ipv4(4443).await.ok()?;
    let host = format!("http://127.0.0.1:{port}");
    let bucket = "faucet-test".to_string();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{host}/storage/v1/b"))
        .json(&serde_json::json!({"name": bucket}))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() && resp.status() != reqwest::StatusCode::CONFLICT {
        eprintln!("Skipping: could not create bucket ({})", resp.status());
        return None;
    }

    // The handle is returned so the container lives exactly as long as the
    // test that owns it: dropping it stops and removes the container.
    // testcontainers-rs has no reaper — a forgotten handle is a leaked
    // container, one per test, forever.
    Some((container, host, bucket))
}

/// Upload an object via fake-gcs-server's REST surface.
async fn seed_object(host: &str, bucket: &str, name: &str, body: &str, content_type: &str) {
    seed_bytes(host, bucket, name, body.as_bytes().to_vec(), content_type).await;
}

async fn seed_bytes(host: &str, bucket: &str, name: &str, body: Vec<u8>, content_type: &str) {
    let client = reqwest::Client::new();
    let url = format!(
        "{host}/upload/storage/v1/b/{bucket}/o?uploadType=media&name={}",
        faucet_core::encode_url_component(name)
    );
    client
        .post(url)
        .header("Content-Type", content_type)
        .body(body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
}

#[tokio::test]
async fn source_reads_json_lines() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "data/users.jsonl",
        "{\"id\":1,\"name\":\"Alice\"}\n{\"id\":2,\"name\":\"Bob\"}\n",
        "application/x-ndjson",
    )
    .await;

    let config = GcsSourceConfig::new(&bucket)
        .prefix("data/")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(records.len(), 2);
    let ids: Vec<i64> = records.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, vec![1, 2]);
}

/// Under `verify_checksum` a JSON Lines object is verified before it is paged.
#[tokio::test]
async fn checksummed_json_lines_page_after_verification() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let body: String = (0..5).map(|i| format!("{{\"id\":{i}}}\n")).collect();
    seed_object(
        &host,
        &bucket,
        "v/rows.jsonl",
        &body,
        "application/x-ndjson",
    )
    .await;
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("v/")
            .with_batch_size(2)
            .verify_checksum(true)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let ids: Vec<i64> = stream_all(&source)
        .await
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, (0..5).collect::<Vec<i64>>());
}

/// Each listing page is metered as one `list` round trip.
#[tokio::test]
async fn listing_pages_are_metered() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for n in 0..3 {
        seed_object(
            &host,
            &bucket,
            &format!("m/{n}.jsonl"),
            "{\"id\":1}\n",
            "application/x-ndjson",
        )
        .await;
    }
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("m/")
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    source.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "gcs",
        )
        .with_meter(meter.clone()),
    ));
    assert_eq!(
        source
            .fetch_with_context(&HashMap::new())
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(meter.snapshot().source_roundtrips.get("list"), Some(&1));
}

#[tokio::test]
async fn source_reads_json_array() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "data/users.json",
        "[{\"id\":1},{\"id\":2},{\"id\":3}]",
        "application/json",
    )
    .await;

    let config = GcsSourceConfig::new(&bucket)
        .prefix("data/")
        .file_format(GcsFileFormat::JsonArray)
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(records.len(), 3);
}

#[tokio::test]
async fn source_reads_raw_text() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(&host, &bucket, "raw/a.txt", "hello world", "text/plain").await;

    let config = GcsSourceConfig::new(&bucket)
        .prefix("raw/")
        .file_format(GcsFileFormat::RawText)
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["key"], "raw/a.txt");
    assert_eq!(records[0]["content"], "hello world");
}

#[tokio::test]
async fn source_object_keys_skips_listing() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "a.jsonl",
        "{\"v\":1}\n",
        "application/x-ndjson",
    )
    .await;
    seed_object(
        &host,
        &bucket,
        "b.jsonl",
        "{\"v\":2}\n",
        "application/x-ndjson",
    )
    .await;
    seed_object(
        &host,
        &bucket,
        "c.jsonl",
        "{\"v\":3}\n",
        "application/x-ndjson",
    )
    .await;

    let config = GcsSourceConfig::new(&bucket)
        .object_keys(vec!["a.jsonl".into(), "c.jsonl".into()])
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    let mut vs: Vec<i64> = records.iter().map(|r| r["v"].as_i64().unwrap()).collect();
    vs.sort();
    assert_eq!(vs, vec![1, 3]);
}

#[tokio::test]
async fn source_stream_pages_batch_size_zero_yields_one_page_per_object() {
    use futures::StreamExt;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "p/a.jsonl",
        "{\"id\":1}\n{\"id\":2}\n",
        "application/x-ndjson",
    )
    .await;
    seed_object(
        &host,
        &bucket,
        "p/b.jsonl",
        "{\"id\":3}\n",
        "application/x-ndjson",
    )
    .await;

    let config = GcsSourceConfig::new(&bucket)
        .prefix("p/")
        .with_batch_size(0)
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let ctx = HashMap::new();
    let mut stream = source.stream_pages(&ctx, 0);
    let mut pages = Vec::new();
    while let Some(p) = stream.next().await {
        pages.push(p.unwrap());
    }
    assert_eq!(pages.len(), 2);
}

/// #619 — `concurrency` on the streaming path. `stream_pages` used to read
/// objects strictly one at a time, so the field was accepted and ignored. The
/// prefetch that fixed it is *ordered*, so records must still arrive in
/// listing order — an unordered look-ahead would interleave objects by
/// completion time and change the sequence a downstream sink writes.
#[tokio::test]
async fn source_streams_objects_concurrently_in_listing_order() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for i in 1..=12i64 {
        seed_object(
            &host,
            &bucket,
            &format!("data/part-{i:04}.jsonl"),
            &format!("{{\"id\":{i}}}\n"),
            "application/x-ndjson",
        )
        .await;
    }

    let config = GcsSourceConfig::new(&bucket)
        .prefix("data/")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host)
        .concurrency(6);
    let source = GcsSource::new(config).await.unwrap();
    let ids: Vec<i64> = stream_all(&source)
        .await
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, (1..=12).collect::<Vec<i64>>());
}

/// A `buffered(0)` stream yields nothing forever, so `concurrency: 0` must be
/// clamped to a serial read rather than stalling.
#[tokio::test]
async fn source_concurrency_zero_reads_serially_rather_than_stalling() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for i in 1..=3i64 {
        seed_object(
            &host,
            &bucket,
            &format!("zero/part-{i:04}.jsonl"),
            &format!("{{\"id\":{i}}}\n"),
            "application/x-ndjson",
        )
        .await;
    }
    let config = GcsSourceConfig::new(&bucket)
        .prefix("zero/")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host)
        .concurrency(0);
    let source = GcsSource::new(config).await.unwrap();
    let records = tokio::time::timeout(std::time::Duration::from_secs(60), stream_all(&source))
        .await
        .expect("concurrency 0 must not stall");
    assert_eq!(records.len(), 3);
}

async fn stream_all(source: &GcsSource) -> Vec<serde_json::Value> {
    use futures::StreamExt;
    let ctx = HashMap::new();
    let mut stream = source.stream_pages(&ctx, 1000);
    let mut out = Vec::new();
    while let Some(page) = stream.next().await {
        out.extend(page.unwrap().records);
    }
    out
}

/// The preflight probe lists the bucket, so against the emulator it passes, and
/// against a bucket that does not exist it reports a failed probe, not an error.
#[tokio::test]
async fn preflight_check_passes_and_fails_against_the_emulator() {
    use faucet_core::Source as _;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let ctx = faucet_core::check::CheckContext::default();
    for (name, want_ok) in [(bucket.as_str(), true), ("no-such-bucket", false)] {
        let c = GcsSource::new(
            GcsSourceConfig::new(name)
                .auth(GcsCredentials::Anonymous)
                .storage_host(&host),
        )
        .await
        .unwrap();
        let report = c.check(&ctx).await.unwrap();
        assert_eq!(report.failed_count() == 0, want_ok, "{name}: {report:?}");
    }
}

/// Hash-modulo shards partition the listed objects: disjoint, and together
/// they cover every object.
#[tokio::test]
async fn shards_partition_the_listing() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for i in 0..8i64 {
        seed_object(
            &host,
            &bucket,
            &format!("shard/part-{i}.jsonl"),
            &format!("{{\"id\":{i}}}\n"),
            "application/x-ndjson",
        )
        .await;
    }
    let config = GcsSourceConfig::new(&bucket)
        .prefix("shard/")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let probe = GcsSource::new(config.clone()).await.unwrap();
    assert!(probe.is_shardable());
    let shards = probe.enumerate_shards(3).await.unwrap();
    assert_eq!(shards.len(), 3);
    let mut seen = Vec::new();
    for shard in &shards {
        let source = GcsSource::new(config.clone()).await.unwrap();
        source.apply_shard(shard).await.unwrap();
        seen.extend(
            stream_all(&source)
                .await
                .iter()
                .map(|r| r["id"].as_i64().unwrap()),
        );
    }
    seen.sort();
    assert_eq!(seen, (0..8).collect::<Vec<i64>>());
}

/// A key that does not exist fails the read with a typed error naming it.
#[tokio::test]
async fn missing_object_key_is_a_typed_error() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for format in [GcsFileFormat::JsonLines, GcsFileFormat::JsonArray] {
        let source = GcsSource::new(
            GcsSourceConfig::new(&bucket)
                .object_keys(vec!["nope/missing.jsonl".into()])
                .file_format(format)
                .auth(GcsCredentials::Anonymous)
                .storage_host(&host),
        )
        .await
        .unwrap();
        let err = source
            .fetch_with_context(&HashMap::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("nope/missing.jsonl"), "{err}");
    }
}

#[cfg(feature = "compression")]
#[tokio::test]
async fn gzip_objects_are_decompressed_by_extension() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let body = faucet_core::compression::compress_buf(
        b"{\"id\":1}\n{\"id\":2}\n",
        faucet_core::compression::Compression::Gzip,
    )
    .unwrap();
    seed_bytes(&host, &bucket, "gz/a.jsonl.gz", body, "application/gzip").await;
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("gz/")
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let ids: Vec<i64> = stream_all(&source)
        .await
        .iter()
        .map(|r| r["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 2]);
}

#[cfg(feature = "file-format-csv")]
#[tokio::test]
async fn csv_objects_decode_through_the_shared_format_layer() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "csv/a.csv",
        "id,name\n1,ann\n2,bo\n",
        "text/csv",
    )
    .await;
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("csv/")
            .file_format(GcsFileFormat::Csv)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let rows = stream_all(&source).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["name"], "bo");
    let fetched = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(fetched, rows, "fetch_all reads CSV through the page stream");
}

#[tokio::test]
async fn markers_are_skipped_and_whole_objects_are_capped() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    seed_object(
        &host,
        &bucket,
        "mk/a.json",
        r#"[{"id":1}]"#,
        "application/json",
    )
    .await;
    seed_object(&host, &bucket, "mk/_SUCCESS", "", "text/plain").await;
    seed_object(&host, &bucket, "mk/.a.json.crc", "crc", "text/plain").await;
    let config = || {
        GcsSourceConfig::new(&bucket)
            .prefix("mk/")
            .file_format(GcsFileFormat::JsonArray)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host)
    };
    let source = GcsSource::new(config()).await.unwrap();
    assert_eq!(
        source.fetch_with_context(&HashMap::new()).await.unwrap(),
        vec![serde_json::json!({"id": 1})]
    );
    let mut capped = config();
    capped.max_object_bytes = 4;
    let err = GcsSource::new(capped)
        .await
        .unwrap()
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("max_object_bytes"), "{err}");
    let mut bad = config();
    bad.include = Some("[".into());
    assert!(GcsSource::new(bad).await.is_err());

    // A streamed JSON Lines object is bounded per line, not as a whole: short
    // lines read past the cap, a newline-free object fails.
    let short: String = (0..50).map(|i| format!("{{\"i\":{i}}}\n")).collect();
    seed_object(&host, &bucket, "ln/short.jsonl", &short, "text/plain").await;
    let long = format!(
        "[{}]",
        (0..200)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    seed_object(&host, &bucket, "ln2/long.jsonl", &long, "text/plain").await;
    let lines = |prefix: &str| {
        let mut c = GcsSourceConfig::new(&bucket)
            .prefix(prefix)
            .file_format(GcsFileFormat::JsonLines)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host);
        c.max_object_bytes = 64;
        c
    };
    let short = GcsSource::new(lines("ln/")).await.unwrap();
    assert_eq!(stream_all(&short).await.len(), 50);
    let long = GcsSource::new(lines("ln2/")).await.unwrap();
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

#[cfg(feature = "arrow")]
fn parquet_bytes(rows: &[serde_json::Value], row_group: usize) -> Vec<u8> {
    let batch = faucet_core::columnar::values_to_record_batch_inferred(rows).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(row_group))
        .build();
    let mut buf = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buf
}

/// Parquet is read row group by row group through ranged reads (#619), and
/// `verify_checksum` falls back to reading the whole object; both yield every
/// row, on the record path and the columnar path.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_reads_by_row_group_and_whole_object() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows: Vec<_> = (0..5).map(|i| serde_json::json!({"id": i})).collect();
    seed_bytes(
        &host,
        &bucket,
        "pq/a.parquet",
        parquet_bytes(&rows, 2),
        "application/vnd.apache.parquet",
    )
    .await;

    for verify_checksum in [false, true] {
        let source = GcsSource::new(
            GcsSourceConfig::new(&bucket)
                .prefix("pq/")
                .file_format(GcsFileFormat::Parquet)
                .with_batch_size(2)
                .verify_checksum(verify_checksum)
                .auth(GcsCredentials::Anonymous)
                .storage_host(&host),
        )
        .await
        .unwrap();
        let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
        source.set_roundtrip_recorder(std::sync::Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Source,
                "p",
                "r",
                "gcs",
            )
            .with_meter(meter.clone()),
        ));
        let ids: Vec<i64> = stream_all(&source)
            .await
            .iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect();
        assert_eq!(
            ids,
            (0..5).collect::<Vec<i64>>(),
            "verify_checksum={verify_checksum}"
        );
        assert!(
            meter
                .snapshot()
                .source_roundtrips
                .get("get")
                .is_some_and(|n| *n >= 1),
            "verify_checksum={verify_checksum}"
        );
        assert_eq!(
            source
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .len(),
            5
        );

        assert!(source.supports_columnar());
        use futures::StreamExt;
        let ctx = HashMap::new();
        let mut batches = source.stream_batches(&ctx, 2);
        let mut total = 0;
        while let Some(page) = batches.next().await {
            total += page.unwrap().batch.num_rows();
        }
        assert_eq!(total, 5, "verify_checksum={verify_checksum}");
    }
}

/// A column chunk longer than `max_object_bytes` is refused before it is
/// requested.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_ranges_respect_max_object_bytes() {
    use futures::StreamExt;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows: Vec<_> = (0..4_000)
        .map(|i| serde_json::json!({"id": i, "payload": format!("{i:0100}")}))
        .collect();
    seed_bytes(
        &host,
        &bucket,
        "cap/a.parquet",
        parquet_bytes(&rows, 4_000),
        "application/octet-stream",
    )
    .await;
    let source = |max: u64| {
        let mut cfg = GcsSourceConfig::new(&bucket)
            .prefix("cap/")
            .file_format(GcsFileFormat::Parquet)
            .with_batch_size(1_000)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host);
        cfg.max_object_bytes = max;
        GcsSource::new(cfg)
    };
    let capped = source(64 * 1024).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = capped.stream_pages(&ctx, 1_000);
    let e = loop {
        match pages.next().await.expect("the capped read fails") {
            Ok(_) => continue,
            Err(e) => break e.to_string(),
        }
    };
    assert!(
        e.contains("cap/a.parquet") && e.contains("max_object_bytes"),
        "{e}"
    );
    let roomy = source(1 << 30).await.unwrap();
    let mut pages = roomy.stream_pages(&ctx, 1_000);
    let mut n = 0;
    while let Some(page) = pages.next().await {
        n += page.unwrap().records.len();
    }
    assert_eq!(n, 4_000);
}

/// Every ranged read is pinned to the generation that located the footer, so
/// replacing the object mid-read fails the read instead of mixing versions.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_replaced_mid_read_fails_rather_than_mixing_versions() {
    use futures::StreamExt;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows: Vec<_> = (0..10).map(|i| serde_json::json!({"id": i})).collect();
    seed_bytes(
        &host,
        &bucket,
        "swap/a.parquet",
        parquet_bytes(&rows, 2),
        "application/octet-stream",
    )
    .await;
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("swap/")
            .file_format(GcsFileFormat::Parquet)
            .with_batch_size(2)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);
    let first = pages.next().await.unwrap().unwrap();
    assert_eq!(first.records[0]["id"], 0);
    let replaced: Vec<_> = (100..110).map(|i| serde_json::json!({"id": i})).collect();
    seed_bytes(
        &host,
        &bucket,
        "swap/a.parquet",
        parquet_bytes(&replaced, 2),
        "application/octet-stream",
    )
    .await;
    let mut failed = false;
    while let Some(page) = pages.next().await {
        match page {
            Ok(p) => assert!(
                p.records.iter().all(|r| r["id"].as_i64().unwrap() < 100),
                "rows from the replacement leaked into the read: {:?}",
                p.records
            ),
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    assert!(failed, "a replaced object must fail the read");
}

/// Objects under one prefix must share a schema on the columnar path.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_schema_mismatch_across_objects_is_an_error() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let a = parquet_bytes(&[serde_json::json!({"id": 1})], 10);
    let b = parquet_bytes(&[serde_json::json!({"name": "x"})], 10);
    seed_bytes(
        &host,
        &bucket,
        "mix/a.parquet",
        a,
        "application/vnd.apache.parquet",
    )
    .await;
    seed_bytes(
        &host,
        &bucket,
        "mix/b.parquet",
        b,
        "application/vnd.apache.parquet",
    )
    .await;
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("mix/")
            .file_format(GcsFileFormat::Parquet)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    use futures::StreamExt;
    let ctx = HashMap::new();
    let mut batches = source.stream_batches(&ctx, 0);
    let mut err = None;
    while let Some(page) = batches.next().await {
        if let Err(e) = page {
            err = Some(e);
            break;
        }
    }
    let err = err.expect("schema mismatch must fail");
    assert!(err.to_string().contains("mix/b.parquet"), "{err}");

    let jsonl = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("mix/")
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    assert!(!jsonl.supports_columnar());
    let mut non_parquet = jsonl.stream_batches(&ctx, 0);
    assert!(non_parquet.next().await.unwrap().is_err());
}

/// Writer key-value metadata (`pandas`, `ARROW:schema`) is not a schema
/// difference: two objects with the same columns read as one schema.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_objects_differing_only_in_writer_metadata_read_as_one_schema() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use futures::StreamExt;
    use std::sync::Arc;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let write = |metadata: HashMap<String, String>, id: i64| {
        let schema = Arc::new(
            Schema::new(vec![Field::new("id", DataType::Int64, false)]).with_metadata(metadata),
        );
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![id]))])
                .unwrap();
        let mut buf = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    };
    let plain = write(HashMap::new(), 1);
    let tagged = write(
        HashMap::from([("pandas".to_string(), "{\"index_columns\":[]}".to_string())]),
        2,
    );
    for (name, body) in [("meta/a.parquet", plain), ("meta/b.parquet", tagged)] {
        seed_bytes(&host, &bucket, name, body, "application/vnd.apache.parquet").await;
    }
    let source = GcsSource::new(
        GcsSourceConfig::new(&bucket)
            .prefix("meta/")
            .file_format(GcsFileFormat::Parquet)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host),
    )
    .await
    .unwrap();
    let ctx = HashMap::new();
    let mut batches = source.stream_batches(&ctx, 0);
    let mut rows = 0;
    while let Some(page) = batches.next().await {
        rows += page
            .expect("writer metadata is not a schema difference")
            .batch
            .num_rows();
    }
    assert_eq!(rows, 2);
}

/// Avro and ORC objects (#719): resolved against the first object's schema on
/// the row path and the columnar path alike.
#[cfg(all(feature = "file-format-avro", feature = "file-format-orc"))]
#[tokio::test]
async fn avro_and_orc_objects_decode_on_both_paths() {
    use faucet_core::{AvroCodec, AvroOptions, OrcOptions};
    use futures::StreamExt;
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let avro = |r: Vec<serde_json::Value>| {
        faucet_core::file_format::avro::encode(
            &r,
            &AvroOptions {
                schema: None,
                codec: AvroCodec::Zstd,
                ..Default::default()
            },
        )
        .expect("encode avro")
    };
    let ct = "application/octet-stream";
    seed_bytes(
        &host,
        &bucket,
        "avro/a.avro",
        avro(vec![serde_json::json!({"id": 1})]),
        ct,
    )
    .await;
    seed_bytes(
        &host,
        &bucket,
        "avro/b.avro",
        avro(vec![serde_json::json!({"id": 2})]),
        ct,
    )
    .await;
    seed_bytes(
        &host,
        &bucket,
        "bad/a.avro",
        avro(vec![serde_json::json!({"id": 1})]),
        ct,
    )
    .await;
    seed_bytes(
        &host,
        &bucket,
        "bad/b.avro",
        avro(vec![serde_json::json!({"id": false})]),
        ct,
    )
    .await;
    seed_bytes(
        &host,
        &bucket,
        "orc/p.orc",
        include_bytes!("../../../core/tests/fixtures/orc/people.orc").to_vec(),
        ct,
    )
    .await;
    let build = |prefix: &str, fmt: GcsFileFormat| {
        GcsSourceConfig::new(&bucket)
            .prefix(prefix)
            .file_format(fmt)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host)
    };
    async fn columnar(src: &GcsSource) -> Result<usize, String> {
        let ctx = HashMap::new();
        let mut batches = src.stream_batches(&ctx, 0);
        let mut n = 0;
        while let Some(page) = batches.next().await {
            n += page.map_err(|e| e.to_string())?.num_rows();
        }
        Ok(n)
    }

    let src = GcsSource::new(build("avro/", GcsFileFormat::Avro))
        .await
        .unwrap();
    assert!(src.supports_columnar());
    let rows = stream_all(&src).await;
    assert_eq!(
        rows,
        vec![serde_json::json!({"id": 1}), serde_json::json!({"id": 2})]
    );
    assert_eq!(src.fetch_with_context(&HashMap::new()).await.unwrap(), rows);
    assert_eq!(columnar(&src).await, Ok(2));

    let bad = GcsSource::new(build("bad/", GcsFileFormat::Avro))
        .await
        .unwrap();
    let err = columnar(&bad).await.expect_err("conflict");
    assert!(
        err.contains("bad/a.avro") && err.contains("bad/b.avro"),
        "{err}"
    );

    let mut cfg = build("orc/", GcsFileFormat::Orc);
    cfg.orc = OrcOptions {
        columns: Some(vec!["id".into()]),
    };
    let orc = GcsSource::new(cfg.with_batch_size(1)).await.unwrap();
    assert_eq!(stream_all(&orc).await.len(), 3);
    assert_eq!(columnar(&orc).await, Ok(3));
}

/// `parquet.columns` (#777) projects on the ranged and the buffered path;
/// an unknown column names the object.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn parquet_columns_project_on_both_read_paths() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows: Vec<_> = (0..5)
        .map(|i| serde_json::json!({"id": i, "name": format!("n{i}")}))
        .collect();
    seed_bytes(
        &host,
        &bucket,
        "proj/a.parquet",
        parquet_bytes(&rows, 2),
        "application/vnd.apache.parquet",
    )
    .await;
    let build = |cols: &'static [&'static str], verify: bool| {
        GcsSource::new(
            GcsSourceConfig::new(&bucket)
                .prefix("proj/")
                .file_format(GcsFileFormat::Parquet)
                .verify_checksum(verify)
                .parquet_columns(cols.iter().copied())
                .auth(GcsCredentials::Anonymous)
                .storage_host(&host),
        )
    };
    for verify in [false, true] {
        let got = stream_all(&build(&["name"], verify).await.unwrap()).await;
        assert_eq!(got.len(), 5);
        assert_eq!(got[0], serde_json::json!({"name": "n0"}), "verify={verify}");
    }
    let err = build(&["nope"], false)
        .await
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("`nope`") && err.contains("proj/a.parquet"),
        "{err}"
    );
}

/// #789 FILE-06: a sink's scratch files and an uncommitted overwrite's swap
/// area under the prefix are not data.
#[tokio::test]
async fn a_sinks_unfinished_output_is_not_listed() {
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    for (name, body) in [
        ("o/a.jsonl", "{\"id\":1}\n"),
        ("o/a.jsonl.faucet-tmp", "{\"id\":2}\n"),
        ("o/.faucet-overwrite-a.jsonl/a.jsonl", "{\"id\":3}\n"),
    ] {
        seed_object(&host, &bucket, name, body, "application/x-ndjson").await;
    }
    let config = GcsSourceConfig::new(&bucket)
        .prefix("o/")
        .auth(GcsCredentials::Anonymous)
        .storage_host(&host);
    let source = GcsSource::new(config).await.unwrap();
    let records = source.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    let datasets = source.discover().await.unwrap();
    assert!(datasets.iter().all(|d| !d.name.contains("faucet")));
}

/// [`spawn_fake_gcs_inner`], failing instead of skipping when `FAUCET_REQUIRE_BACKENDS`
/// is set — CI provides Docker, so an unavailable backend is a failure there.
async fn spawn_fake_gcs() -> Option<(ContainerAsync<GenericImage>, String, String)> {
    let started = spawn_fake_gcs_inner().await;
    if started.is_none() {
        faucet_conformance::containers::backend_missing(
            "spawn_fake_gcs: the test backend is unavailable",
        );
    }
    started
}

/// XML and Excel objects, written by the shared encoder, decode back (#967).
#[cfg(all(feature = "file-format-xml", feature = "file-format-excel"))]
#[tokio::test]
async fn source_reads_xml_and_xlsx_objects() {
    use faucet_core::file_format::{FileFormat, FormatOptions, encode};
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows = vec![
        serde_json::json!({"id": "1", "name": "ada"}),
        serde_json::json!({"id": "2", "name": "grace"}),
    ];
    for (format, shared, name) in [
        (GcsFileFormat::Xml, FileFormat::Xml, "xml/rows.xml"),
        (GcsFileFormat::Xlsx, FileFormat::Xlsx, "xlsx/rows.xlsx"),
    ] {
        let body = encode(&rows, shared, &FormatOptions::default()).unwrap();
        seed_bytes(&host, &bucket, name, body, "application/octet-stream").await;
        let prefix = name.split('/').next().unwrap();
        let source = GcsSource::new(
            GcsSourceConfig::new(&bucket)
                .prefix(format!("{prefix}/"))
                .file_format(format)
                .auth(GcsCredentials::Anonymous)
                .storage_host(&host),
        )
        .await
        .unwrap();
        assert_eq!(stream_all(&source).await, rows, "{shared:?}");
    }
}

/// The first error a stream of pages ends with.
#[cfg(all(feature = "file-format-avro", feature = "file-format-excel"))]
async fn first_error<S>(mut pages: S) -> faucet_core::FaucetError
where
    S: futures::Stream<Item = Result<faucet_core::StreamPage, faucet_core::FaucetError>> + Unpin,
{
    use futures::StreamExt;
    loop {
        match pages.next().await {
            Some(Ok(_)) => {}
            Some(Err(e)) => return e,
            None => panic!("the stream ended without an error"),
        }
    }
}

#[cfg(all(feature = "file-format-avro", feature = "file-format-excel"))]
#[tokio::test]
async fn objects_that_decode_past_max_decoded_bytes_are_refused() {
    use faucet_core::file_format::{FileFormat, FormatOptions, encode};
    let Some((_gcs, host, bucket)) = spawn_fake_gcs().await else {
        return;
    };
    let rows = vec![serde_json::json!({"id": "1", "name": "ada"})];
    for (format, shared, name) in [
        (GcsFileFormat::Avro, FileFormat::Avro, "big-avro/a.avro"),
        (GcsFileFormat::Xlsx, FileFormat::Xlsx, "big-xlsx/a.xlsx"),
    ] {
        let body = encode(&rows, shared, &FormatOptions::default()).unwrap();
        seed_bytes(&host, &bucket, name, body, "application/octet-stream").await;
        let prefix = name.split('/').next().unwrap();
        let mut config = GcsSourceConfig::new(&bucket)
            .prefix(format!("{prefix}/"))
            .file_format(format)
            .auth(GcsCredentials::Anonymous)
            .storage_host(&host);
        config.max_decoded_bytes = Some(64);
        let source = GcsSource::new(config).await.unwrap();
        let ctx: HashMap<String, serde_json::Value> = HashMap::new();
        let err = first_error(source.stream_pages(&ctx, 0)).await;
        assert!(
            err.to_string().contains("max_decoded_bytes"),
            "{shared:?}: {err}"
        );
    }
}
