//! Native byte-passthrough (#633), OData fan-out discovery + key-range
//! partitioning (#479/#512), and the generic `discovery:` recipe (#647) —
//! driven end-to-end against wiremock, so the streaming/discovery code paths
//! are exercised over real HTTP rather than only through their pure helpers.

use faucet_core::Source;
use faucet_source_rest::{RestStream, RestStreamConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, Respond, ResponseTemplate};

/// A CSV async job: submit → poll (complete) → fetch, two locator pages.
fn csv_job(server: &MockServer) -> Value {
    let _ = server;
    json!({
        "submit": { "method": "POST", "url": "/jobs", "json": { "query": "SELECT Id FROM Lead" } },
        "job_id": "$.id",
        "poll": { "url": "/jobs/${job_id}", "interval_secs": 0, "timeout_secs": 30 },
        "status": { "path": "$.state", "success": ["Complete"], "failure": ["Failed"] },
        "fetch": {
            "method": "GET",
            "url": "/jobs/${job_id}/result",
            "locator_header": "X-Locator",
            "locator_param": "locator"
        }
    })
}

/// Fetch responder: page 1 carries a locator, page 2 is terminal.
struct TwoCsvPages(Arc<AtomicUsize>);
impl Respond for TwoCsvPages {
    fn respond(&self, _: &wiremock::Request) -> ResponseTemplate {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            ResponseTemplate::new(200)
                .insert_header("X-Locator", "loc2")
                .set_body_string("id,name\n1,alice\n")
        } else {
            ResponseTemplate::new(200).set_body_string("id,name\n2,bob\n")
        }
    }
}

async fn mount_csv_job(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "job-1" })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/jobs/job-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "state": "Complete" })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/jobs/job-1/result"))
        .respond_with(TwoCsvPages(Arc::new(AtomicUsize::new(0))))
        .mount(server)
        .await;
}

fn csv_native_config(server: &MockServer) -> RestStreamConfig {
    let mut cfg = RestStreamConfig::new(&server.uri(), "");
    cfg.async_job = Some(serde_json::from_value(csv_job(server)).unwrap());
    cfg.response_format = faucet_source_rest::ResponseFormat::Csv;
    cfg
}

/// Drain a `NativeBatch` payload into bytes (both variants).
async fn drain(batch: faucet_core::NativeBatch) -> Vec<u8> {
    match batch.payload {
        faucet_core::NativePayload::Bytes(b) => b,
        faucet_core::NativePayload::Stream(mut s) => {
            let mut out = Vec::new();
            while let Some(chunk) = s.next().await {
                out.extend_from_slice(&chunk.unwrap());
            }
            out
        }
    }
}

#[tokio::test]
async fn stream_native_emits_ndjson_per_locator_page() {
    let server = MockServer::start().await;
    mount_csv_job(&server).await;
    let stream = RestStream::new(csv_native_config(&server)).unwrap();
    assert_eq!(
        stream.native_output_formats(),
        &[faucet_core::NativeFormat::NdJson]
    );

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_native(&ctx, faucet_core::NativeFormat::NdJson, 1000);
    let mut bodies = Vec::new();
    while let Some(b) = batches.next().await {
        let b = b.unwrap();
        assert_eq!(b.format, faucet_core::NativeFormat::NdJson);
        bodies.push(drain(b).await);
    }

    // One batch per locator page, each already NDJSON — byte-identical to what
    // the `Value` path would have produced (all-String fields, header keys).
    assert_eq!(bodies.len(), 2, "one native batch per locator page");
    assert_eq!(bodies[0], b"{\"id\":\"1\",\"name\":\"alice\"}\n".to_vec());
    assert_eq!(bodies[1], b"{\"id\":\"2\",\"name\":\"bob\"}\n".to_vec());
}

/// #635 — the Arrow-columnar twin of the native path, over the same job.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn stream_batches_emits_record_batches_matching_the_value_path() {
    let server = MockServer::start().await;
    mount_csv_job(&server).await;
    let stream = RestStream::new(csv_native_config(&server)).unwrap();
    assert!(
        stream.supports_columnar(),
        "a CSV async job with a header locator and no custom decode is columnar"
    );

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_batches(&ctx, 1000);
    let mut rows: Vec<Value> = Vec::new();
    let mut pages = 0usize;
    while let Some(p) = batches.next().await {
        let p = p.unwrap();
        pages += 1;
        rows.extend(faucet_core::columnar::record_batch_to_values(&p.batch).unwrap());
    }
    assert_eq!(pages, 2, "one batch per locator page");

    // The guarantee that makes automatic path selection safe: identical data
    // to the `Value` path over the same job.
    let server2 = MockServer::start().await;
    mount_csv_job(&server2).await;
    let value_stream = RestStream::new(csv_native_config(&server2)).unwrap();
    let mut vpages = <RestStream as faucet_core::Source>::stream_pages(&value_stream, &ctx, 1000);
    let mut vrows: Vec<Value> = Vec::new();
    while let Some(p) = vpages.next().await {
        vrows.extend(p.unwrap().records);
    }
    assert_eq!(rows, vrows, "columnar and Value paths must agree exactly");
    assert_eq!(
        rows,
        vec![
            json!({ "id": "1", "name": "alice" }),
            json!({ "id": "2", "name": "bob" }),
        ]
    );
}

/// The gate must be closed for every shape the row-at-a-time decoder cannot
/// serve, or the pipeline silently selects a path that mis-decodes.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn the_columnar_gate_is_closed_for_shapes_it_cannot_serve() {
    let server = MockServer::start().await;

    // No async job at all.
    let plain = RestStream::new(RestStreamConfig::new(&server.uri(), "/x")).unwrap();
    assert!(!plain.supports_columnar());

    // JSON async job — only CSV decodes row-at-a-time.
    let mut json_job = csv_native_config(&server);
    json_job.response_format = faucet_source_rest::ResponseFormat::Json;
    assert!(!RestStream::new(json_job).unwrap().supports_columnar());

    // A body locator needs the parsed document this path never materializes:
    // a CSV read with one is refused at construction (R68), so the columnar
    // gate can never see it.
    let mut body_loc = csv_native_config(&server);
    let mut job = csv_job(&server);
    job["fetch"]["locator_body"] = json!("$.next");
    body_loc.async_job = Some(serde_json::from_value(job).unwrap());
    let err = RestStream::new(body_loc)
        .err()
        .expect("a csv read with a body locator is refused")
        .to_string();
    assert!(err.contains("locator_body"), "{err}");
}

#[tokio::test]
async fn stream_native_rejects_a_format_it_does_not_emit() {
    let server = MockServer::start().await;
    mount_csv_job(&server).await;
    let stream = RestStream::new(csv_native_config(&server)).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_native(&ctx, faucet_core::NativeFormat::Csv, 1000);
    let err = batches
        .next()
        .await
        .expect("a batch result")
        .expect_err("Csv is not emitted");
    assert!(err.to_string().contains("only emits NdJson"), "{err}");
}

#[tokio::test]
async fn stream_native_incremental_emits_trailing_bookmark_batch() {
    let server = MockServer::start().await;
    mount_csv_job(&server).await;
    let mut cfg = csv_native_config(&server);
    cfg.replication_method = faucet_core::ReplicationMethod::Incremental;
    cfg.replication_key = Some("SystemModstamp".into());
    let stream = RestStream::new(cfg)
        .unwrap()
        .with_now_override_rfc3339("2026-06-01T12:00:00Z");

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_native(&ctx, faucet_core::NativeFormat::NdJson, 1000);
    let mut bookmarks = Vec::new();
    let mut payloads = Vec::new();
    while let Some(b) = batches.next().await {
        let b = b.unwrap();
        bookmarks.push(b.bookmark.clone());
        payloads.push(drain(b).await);
    }
    // Two data batches (no bookmark) + a final empty batch carrying the
    // run-start-minus-lookback bookmark.
    assert_eq!(bookmarks.len(), 3);
    assert!(bookmarks[0].is_none() && bookmarks[1].is_none());
    assert_eq!(bookmarks[2], Some(json!("2026-06-01T11:55:00Z")));
    assert!(payloads[2].is_empty(), "trailing batch carries no rows");
}

// ── OData fan-out discovery (objects + $metadata) ────────────────────────────

const EDMX: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx Version="4.0" xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx">
  <edmx:DataServices>
    <Schema Namespace="Fin" xmlns="http://docs.oasis-open.org/odata/ns/edm">
      <EntityType Name="Ledger">
        <Key><PropertyRef Name="RecId"/></Key>
        <Property Name="RecId" Type="Edm.Int64" Nullable="false"/>
        <Property Name="Amount" Type="Edm.Decimal"/>
      </EntityType>
      <EntityType Name="Dept">
        <Key><PropertyRef Name="Code"/></Key>
        <Property Name="Code" Type="Edm.String" Nullable="false"/>
      </EntityType>
      <EntityContainer Name="C">
        <EntitySet Name="LedgerEntries" EntityType="Fin.Ledger"/>
        <EntitySet Name="Departments" EntityType="Fin.Dept"/>
      </EntityContainer>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>"#;

fn odata_fanout_config(server: &MockServer, partition: Option<Value>) -> RestStreamConfig {
    let mut odata = json!({
        "version": "v4",
        "fan_out": true,
        "objects": "LedgerEntries,Departments",
        "emit": { "table_id": "fno_${name_snake}" }
    });
    if let Some(p) = partition {
        odata["partition"] = p;
    }
    let mut cfg = RestStreamConfig::new(&server.uri(), "/");
    cfg.odata = Some(serde_json::from_value(odata).unwrap());
    cfg
}

#[tokio::test]
async fn odata_discover_types_objects_from_metadata_and_renders_table_ids() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/$metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_string(EDMX))
        .expect(1) // fetched once per source instance, not once per entity
        .mount(&server)
        .await;

    let stream = RestStream::new(odata_fanout_config(&server, None)).unwrap();
    assert!(stream.supports_discover());
    let descs = stream.discover().await.unwrap();

    assert_eq!(descs.len(), 2);
    let ledger = descs.iter().find(|d| d.name == "LedgerEntries").unwrap();
    assert_eq!(ledger.config_patch["odata"]["entity"], "LedgerEntries");
    assert_eq!(
        ledger.sink_patch.as_ref().unwrap()["table_id"],
        "fno_ledger_entries"
    );
    // The EDM types ride on the sink patch, so the sink declares real column
    // types instead of autodetecting (and rejecting a row that doesn't fit).
    let schema = &ledger.sink_patch.as_ref().unwrap()["schema"];
    assert_eq!(schema["properties"]["RecId"]["type"], "integer");
    // Edm.Decimal is exact: declared as decimal text, never a float column.
    assert_eq!(schema["properties"]["Amount"]["type"][0], "string");
    assert_eq!(schema["properties"]["Amount"]["format"], "decimal");
    server.verify().await;
}

#[tokio::test]
async fn odata_discover_falls_back_to_untyped_when_metadata_unavailable() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/$metadata"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let stream = RestStream::new(odata_fanout_config(&server, None)).unwrap();
    let descs = stream.discover().await.unwrap();
    // Still one descriptor per requested object (the run proceeds; the sink
    // autodetects), just with no schema attached.
    assert_eq!(descs.len(), 2);
    assert!(
        descs
            .iter()
            .all(|d| d.sink_patch.as_ref().unwrap().get("schema").is_none()),
        "untyped fallback attaches no schema"
    );
    assert_eq!(
        descs[0].sink_patch.as_ref().unwrap()["table_id"],
        "fno_ledger_entries"
    );
}

#[tokio::test]
async fn odata_discover_stamps_partition_only_for_single_int_key_entities() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/$metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_string(EDMX))
        .mount(&server)
        .await;

    let cfg = odata_fanout_config(
        &server,
        Some(json!({
            "objects": "LedgerEntries,Departments",
            "workers": 6,
            "count": 24
        })),
    );
    let descs = RestStream::new(cfg).unwrap().discover().await.unwrap();

    // Int64 key → resolved partition block with the configured knobs.
    let ledger = descs.iter().find(|d| d.name == "LedgerEntries").unwrap();
    let part = &ledger.config_patch["odata"]["key_ranges"];
    assert_eq!(part["key"], "RecId");
    assert_eq!(part["workers"], 6);
    assert_eq!(part["count"], 24);
    // String key → left sequential (no partition block), logged not failed.
    let dept = descs.iter().find(|d| d.name == "Departments").unwrap();
    assert!(dept.config_patch["odata"].get("key_ranges").is_none());
}

#[tokio::test]
async fn odata_discover_without_objects_lists_every_entity_set() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/$metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_string(EDMX))
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/");
    cfg.odata = Some(serde_json::from_value(json!({ "version": "v4" })).unwrap());
    let descs = RestStream::new(cfg).unwrap().discover().await.unwrap();
    let names: Vec<&str> = descs.iter().map(|d| d.name.as_str()).collect();
    assert!(names.contains(&"LedgerEntries") && names.contains(&"Departments"));
}

#[tokio::test]
async fn discover_without_a_recipe_or_odata_block_is_a_typed_error() {
    let server = MockServer::start().await;
    let stream = RestStream::new(RestStreamConfig::new(&server.uri(), "/")).unwrap();
    assert!(!stream.supports_discover());
    let err = stream.discover().await.expect_err("nothing to discover");
    assert!(err.to_string().contains("`discovery:`"), "{err}");
}

// ── Key-range partitioned extraction ─────────────────────────────────────────

#[tokio::test]
async fn key_range_partitioning_tiles_the_entity_and_suppresses_bookmarks() {
    let server = MockServer::start().await;
    // Key bounds: asc → 1, desc → 8.
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .and(query_param("$orderby", "RecId asc"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": 1 }] })),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .and(query_param("$orderby", "RecId desc"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": 8 }] })),
        )
        .mount(&server)
        .await;
    // Every range page returns one row (no nextLink → one page per range).
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "value": [{ "RecId": 5, "Amount": 1 }] })),
        )
        .mount(&server)
        .await;

    let mut cfg = RestStreamConfig::new(&server.uri(), "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId", "workers": 2, "count": 4 }
        }))
        .unwrap(),
    );
    cfg.records_path = Some("$.value[*]".into());

    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    let mut records = 0usize;
    while let Some(p) = pages.next().await {
        let p = p.unwrap();
        records += p.records.len();
        // Partitioned reads are an intra-run full-table scan: no per-range
        // bookmark may be persisted (it would be a partial high-water mark).
        assert!(
            p.bookmark.is_none(),
            "per-range bookmark must be suppressed"
        );
    }
    assert_eq!(records, 4, "one page per planned range (count: 4)");
}

/// An incremental OData read over key ranges, the range pages each holding
/// one row whose `ts` is `1..=4` in arrival order (`next` adds a next link).
async fn key_range_incremental(
    next: bool,
    max_pages: Option<usize>,
) -> (MockServer, RestStreamConfig) {
    let server = MockServer::start().await;
    for (order, key) in [("RecId asc", 1), ("RecId desc", 8)] {
        Mock::given(method("GET"))
            .and(path("/Ledger"))
            .and(query_param("$orderby", order))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": key }] })),
            )
            .mount(&server)
            .await;
    }
    let n = Arc::new(AtomicUsize::new(0));
    let uri = server.uri();
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(move |_: &wiremock::Request| {
            let ts = n.fetch_add(1, Ordering::SeqCst) + 1;
            let mut body = json!({ "value": [{ "RecId": 5, "ts": ts }] });
            if next {
                body["@odata.nextLink"] = json!(format!("{uri}/Ledger?page={ts}"));
            }
            ResponseTemplate::new(200).set_body_json(body)
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/Ledger")
        .replication_method(faucet_core::ReplicationMethod::Incremental)
        .replication_key("ts");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId", "workers": 2, "count": 4 }
        }))
        .unwrap(),
    );
    cfg.records_path = Some("$.value[*]".into());
    cfg.max_pages = max_pages;
    (server, cfg)
}

#[tokio::test]
async fn an_incremental_key_range_read_persists_the_largest_range_bookmark() {
    let (_server, cfg) = key_range_incremental(false, None).await;
    let stream = RestStream::new(cfg.clone()).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let pages: Vec<_> = <RestStream as Source>::stream_pages(&stream, &ctx, 1000)
        .collect()
        .await;
    let bookmarks: Vec<Value> = pages
        .iter()
        .filter_map(|p| p.as_ref().unwrap().bookmark.clone())
        .collect();
    assert_eq!(bookmarks, vec![json!(4)], "one bookmark, after every range");
    let last = pages.last().unwrap().as_ref().unwrap();
    assert!(last.records.is_empty());

    let (_server, cfg) = key_range_incremental(false, None).await;
    let resumed = RestStream::new(cfg).unwrap();
    resumed.apply_start_bookmark(json!(100)).await.unwrap();
    let records: usize = <RestStream as Source>::stream_pages(&resumed, &ctx, 1000)
        .map(|p| p.unwrap().records.len())
        .fold(0, |a, b| async move { a + b })
        .await;
    assert_eq!(records, 0, "every range filters from the stored bookmark");
}

#[tokio::test]
async fn a_truncated_key_range_fails_an_incremental_read() {
    let (_server, cfg) = key_range_incremental(true, Some(1)).await;
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let pages: Vec<_> = <RestStream as Source>::stream_pages(&stream, &ctx, 1000)
        .collect()
        .await;
    let err = pages
        .into_iter()
        .find_map(Result::err)
        .expect("a truncated range fails the read")
        .to_string();
    assert!(err.contains("max_pages (1)"), "{err}");
}

#[test]
fn key_ranges_refuse_a_persisted_cursor_and_several_requests() {
    let mut cfg = RestStreamConfig::new("http://x", "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId" }
        }))
        .unwrap(),
    );
    let two = cfg
        .clone()
        .add_partition(HashMap::from([("a".to_string(), json!(1))]))
        .add_partition(HashMap::from([("a".to_string(), json!(2))]));
    let err = RestStream::new(two).err().unwrap().to_string();
    assert!(err.contains("several `requests:`"), "{err}");
    let cursor = cfg
        .pagination(faucet_source_rest::PaginationStyle::Cursor {
            next_token_path: "$.next".into(),
            param_name: "c".into(),
        })
        .persist_cursor(true);
    let err = RestStream::new(cursor).err().unwrap().to_string();
    assert!(err.contains("OData key ranges"), "{err}");
}

#[tokio::test]
async fn key_range_partitioning_on_an_empty_entity_yields_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "value": [] })))
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId" }
        }))
        .unwrap(),
    );
    cfg.records_path = Some("$.value[*]".into());
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    assert!(pages.next().await.is_none(), "empty entity → no pages");
}

#[tokio::test]
async fn key_range_partitioning_surfaces_a_non_integer_key() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": "abc" }] })),
        )
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId" }
        }))
        .unwrap(),
    );
    cfg.records_path = Some("$.value[*]".into());
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    let err = pages
        .next()
        .await
        .expect("a page result")
        .expect_err("non-integer key must fail loudly");
    assert!(err.to_string().contains("is not an integer"), "{err}");
}

#[tokio::test]
async fn key_bounds_http_failure_is_a_typed_source_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId" }
        }))
        .unwrap(),
    );
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    let err = pages
        .next()
        .await
        .expect("a page result")
        .expect_err("503 must surface");
    assert!(
        err.to_string().contains("key-bounds returned HTTP 503"),
        "{err}"
    );
}

fn ledger_partitioned(base: &str) -> RestStreamConfig {
    let mut cfg = RestStreamConfig::new(base, "/Ledger");
    cfg.odata = Some(
        serde_json::from_value(json!({
            "version": "v4",
            "entity": "Ledger",
            "partition": { "objects": "Ledger", "key": "RecId" }
        }))
        .unwrap(),
    );
    cfg.records_path = Some("$.value[*]".into());
    cfg.max_retries = 0;
    cfg
}

async fn first_page_error(cfg: RestStreamConfig) -> String {
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    pages
        .next()
        .await
        .expect("a page result")
        .expect_err("the key-bounds request must fail")
        .to_string()
}

#[tokio::test]
async fn key_bounds_transport_failure_is_a_typed_source_error() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let err = first_page_error(ledger_partitioned(&base)).await;
    assert!(err.contains("key-bounds request failed"), "{err}");
}

#[tokio::test]
async fn key_bounds_non_json_body_is_a_typed_source_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
        .mount(&server)
        .await;
    let err = first_page_error(ledger_partitioned(&server.uri())).await;
    assert!(err.contains("key-bounds body"), "{err}");
}

/// Mount key bounds 1..1 and one data row, all requiring `header: value`.
async fn mount_ledger_behind(server: &MockServer, name: &str, value: &str) {
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .and(wiremock::matchers::header(name, value))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": 1 }] })),
        )
        .mount(server)
        .await;
}

async fn drain_records(cfg: RestStreamConfig) -> usize {
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    let mut n = 0;
    while let Some(p) = pages.next().await {
        n += p.expect("a page").records.len();
    }
    n
}

/// The key-bounds requests carry the inline credential: an OAuth2 or
/// token-endpoint bearer fetched through its cache, an API-key header, or
/// custom headers.
#[tokio::test]
async fn key_bounds_requests_carry_every_inline_credential() {
    use faucet_source_rest::Auth;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "access_token": "tok", "expires_in": 3600 })),
        )
        .mount(&server)
        .await;
    mount_ledger_behind(&server, "authorization", "Bearer tok").await;
    mount_ledger_behind(&server, "x-key", "k").await;
    mount_ledger_behind(&server, "x-tenant", "t").await;

    let oauth = ledger_partitioned(&server.uri()).auth(Auth::OAuth2 {
        token_url: format!("{}/token", server.uri()),
        client_id: "id".into(),
        client_secret: "secret".into(),
        scopes: vec![],
        expiry_ratio: 0.9,
    });
    assert_eq!(drain_records(oauth).await, 1);

    let endpoint = ledger_partitioned(&server.uri()).auth(Auth::TokenEndpoint {
        url: format!("{}/token", server.uri()),
        method: reqwest::Method::POST,
        headers: Default::default(),
        body: None,
        token_path: "$.access_token".into(),
        expiry_path: None,
        expiry_ratio: 0.9,
        encoding: Default::default(),
        response_validator: None,
    });
    assert_eq!(drain_records(endpoint).await, 1);

    let mut api_key = ledger_partitioned(&server.uri()).auth(Auth::ApiKey {
        header: "x-key".into(),
        value: "k".into(),
    });
    api_key.timeout = None;
    assert_eq!(drain_records(api_key).await, 1);

    let custom = ledger_partitioned(&server.uri()).auth(Auth::Custom {
        headers: HashMap::from([("x-tenant".to_string(), "t".to_string())]),
    });
    assert_eq!(drain_records(custom).await, 1);
}

// ── Generic `discovery:` recipe ──────────────────────────────────────────────

fn recipe_config(server: &MockServer, recipe: Value) -> RestStreamConfig {
    let mut cfg = RestStreamConfig::new(&server.uri(), "/");
    cfg.discovery = Some(serde_json::from_value(recipe).unwrap());
    cfg
}

#[tokio::test]
async fn discovery_recipe_lists_describes_and_emits_descriptors() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [
                { "name": "Account", "queryable": true },
                { "name": "AccountFeed", "queryable": true },
                { "name": "Secret", "queryable": false }
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/describe/Account"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "fields": [
                { "name": "Id", "type": "id", "nillable": false },
                { "name": "Name", "type": "string", "nillable": true },
                { "name": "Blob", "type": "base64", "nillable": true }
            ]
        })))
        .mount(&server)
        .await;

    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "list": {
                "get": "/objects",
                "items": "$.items[*]",
                "name": "$.name",
                "keep_if": { "path": "$.queryable", "equals": true },
                "exclude_name_suffixes": ["Feed"]
            },
            "describe": {
                "get": "/describe/${name}",
                "fields": "$.fields[*]",
                "field_name": "$.name",
                "field_type": "$.type",
                "field_nullable": "$.nillable",
                "skip_types": ["base64"],
                "type_map": { "id": "string", "string": "string", "*": "string" }
            },
            "emit": {
                "config": { "async_job": { "submit": { "json": { "query": "SELECT ${field_names} FROM ${name}" } } } },
                "table_id": "sf_${name_snake}"
            }
        }),
    ))
    .unwrap();

    let descs = stream.discover().await.unwrap();
    // `keep_if` dropped Secret; `exclude_name_suffixes` dropped AccountFeed.
    assert_eq!(descs.len(), 1);
    let d = &descs[0];
    assert_eq!(d.name, "Account");
    // `${field_names}` rendered from describe, with the skipped type excluded.
    assert_eq!(
        d.config_patch["async_job"]["submit"]["json"]["query"],
        "SELECT Id, Name FROM Account"
    );
    assert_eq!(d.sink_patch.as_ref().unwrap()["table_id"], "sf_account");
    // Typed schema: non-nillable stays a bare type, nillable gains null.
    let props = &d.schema.as_ref().unwrap()["properties"];
    assert_eq!(props["Id"]["type"], "string");
    assert!(props["Name"]["type"].is_array(), "nullable → [type, null]");
}

#[tokio::test]
async fn discovery_recipe_explicit_objects_skip_the_list_request() {
    let server = MockServer::start().await;
    // No /objects mock is mounted: an explicit `objects:` list must not call it.
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "objects": "Lead,Case",
            "emit": { "config": { "path": "/${name_lower}" } }
        }),
    ))
    .unwrap();
    let descs = stream.discover().await.unwrap();
    assert_eq!(descs.len(), 2);
    assert_eq!(descs[0].config_patch["path"], "/lead");
    assert_eq!(descs[1].config_patch["path"], "/case");
    assert!(descs[0].sink_patch.is_none(), "no table_id → no sink patch");
}

#[tokio::test]
async fn discovery_recipe_skips_a_dataset_whose_describe_has_no_fields() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/describe/Empty"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "fields": [] })))
        .mount(&server)
        .await;
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "objects": "Empty",
            "describe": { "get": "/describe/${name}", "fields": "$.fields[*]", "field_name": "$.name" },
            "emit": { "config": { "q": "SELECT ${field_names} FROM ${name}" } }
        }),
    ))
    .unwrap();
    assert!(
        stream.discover().await.unwrap().is_empty(),
        "nothing selectable → dataset skipped"
    );
}

#[tokio::test]
async fn discovery_recipe_list_http_failure_surfaces() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name" },
            "emit": { "config": { "path": "/${name}" } }
        }),
    ))
    .unwrap();
    let err = stream.discover().await.expect_err("500 must surface");
    assert!(err.to_string().contains("discovery list"), "{err}");
}

#[tokio::test]
async fn discovery_recipe_list_non_json_body_is_a_typed_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<html>nope</html>"))
        .mount(&server)
        .await;
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name" },
            "emit": { "config": { "path": "/${name}" } }
        }),
    ))
    .unwrap();
    let err = stream.discover().await.expect_err("non-JSON must surface");
    assert!(err.to_string().contains("invalid JSON"), "{err}");
}

/// API-56: a paginated listing used to contribute only its first page.
#[tokio::test]
async fn discovery_recipe_follows_list_pages() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "c"}], "next": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "b"}, {"name": "a"}], "next": "/objects?page=2"
        })))
        .mount(&server)
        .await;
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name", "next": "$.next" },
            "emit": { "config": { "path": "/${name}" } }
        }),
    ))
    .unwrap();
    let names: Vec<String> = stream
        .discover()
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert_eq!(names, vec!["a", "b", "c"]);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn discovery_list_paging_that_loops_back_fails() {
    let server = MockServer::start().await;
    for (page, next) in [("2", "/objects?page=3"), ("3", "/objects?page=2")] {
        Mock::given(method("GET"))
            .and(path("/objects"))
            .and(query_param("page", page))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "items": [{"name": format!("p{page}")}], "next": next
            })))
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "a"}], "next": "/objects?page=2"
        })))
        .mount(&server)
        .await;
    let stream = RestStream::new(recipe_config(
        &server,
        json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name", "next": "$.next" },
            "emit": { "config": { "path": "/${name}" } }
        }),
    ))
    .unwrap();
    let err = stream.discover().await.unwrap_err().to_string();
    assert!(err.contains("went round a loop"), "{err}");
    assert!(!err.contains("page=2"), "the link is not printed: {err}");
}

#[tokio::test]
async fn discovery_list_links_resolve_under_a_versioned_base_url() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v2/objects"))
        .and(query_param("page", "3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "c"}], "next": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v2/objects"))
        .and(query_param("cursor", "abc"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "b"}], "next": "?page=3"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v2/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "a"}], "next": "/v2/objects?cursor=abc"
        })))
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&format!("{}/v2", server.uri()), "/");
    cfg.discovery = Some(
        serde_json::from_value(json!({
            "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name", "next": "$.next" },
            "emit": { "config": { "path": "/${name}" } }
        }))
        .unwrap(),
    );
    let names: Vec<String> = RestStream::new(cfg)
        .unwrap()
        .discover()
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert_eq!(names, vec!["a", "b", "c"]);
}

#[tokio::test]
async fn key_bounds_probe_waits_out_a_rate_limit_and_sends_only_configured_options() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .and(query_param("$orderby", "RecId asc"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "1"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": 1 }] })),
        )
        .mount(&server)
        .await;
    let mut cfg = ledger_partitioned(&server.uri());
    cfg.max_retries = 3;
    assert_eq!(drain_records(cfg).await, 1);
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|r| !r.url.query().unwrap_or_default().contains("cross-company")),
        "no request may carry an option the config did not set"
    );
    let probes = requests
        .iter()
        .filter(|r| r.url.query().unwrap_or_default().contains("%24top=1"))
        .count();
    assert_eq!(probes, 3, "the rate-limited probe is retried, not fatal");
}

/// A configured `cross-company` scope reaches both key-bound probes, so the
/// bounds cover the same companies the data pages read.
#[tokio::test]
async fn key_bounds_probes_carry_a_configured_cross_company_scope() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "value": [{ "RecId": 1 }] })),
        )
        .mount(&server)
        .await;
    let mut cfg = ledger_partitioned(&server.uri());
    cfg.query_params
        .insert("cross-company".to_string(), "true".to_string());
    assert_eq!(drain_records(cfg).await, 1);
    let requests = server.received_requests().await.unwrap();
    for order in ["RecId asc", "RecId desc"] {
        let probe = requests
            .iter()
            .find(|r| {
                let pairs: Vec<(String, String)> = r.url.query_pairs().into_owned().collect();
                pairs.contains(&("$top".to_string(), "1".to_string()))
                    && pairs.contains(&("$orderby".to_string(), order.to_string()))
            })
            .unwrap_or_else(|| panic!("no {order} key-bound probe"));
        assert!(
            probe
                .url
                .query_pairs()
                .any(|(k, v)| k == "cross-company" && v == "true"),
            "the {order} probe must carry cross-company: {}",
            probe.url
        );
    }
}
