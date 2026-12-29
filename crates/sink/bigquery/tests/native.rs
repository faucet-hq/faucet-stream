//! Integration tests for the BigQuery **native byte-passthrough** load path
//! (#633): `Sink::load_native` uploads NDJSON/CSV bytes directly via a load job.
//! Driven against a wiremock BigQuery so the load-job body (explicit all-STRING
//! schema, `autodetect:false`, write disposition) can be asserted without a real
//! project — and so the row count comes back from `statistics.load.outputRows`.

use std::{collections::HashMap, pin::Pin, sync::Arc};

use faucet_core::{
    FaucetError, MemoryStateStore, NativeBatch, NativeFormat, NativeLoadContext, NativePayload,
    Pipeline, Sink, Source, StateStore, WriteMode, async_trait, state_version::peel_versioned,
};
use faucet_sink_bigquery::{BigQueryCredentials, BigQuerySink, BigQuerySinkConfig};
use gcp_bigquery_client::client_builder::ClientBuilder;
use serde::Serialize;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const PROJECT_ID: &str = "p";
const DATASET_ID: &str = "d";
const TABLE_ID: &str = "t";
const AUTH_TOKEN_PATH: &str = "/:o/oauth2/token";
const AUTH_SCOPE_BASE: &str = "/auth/bigquery";

#[derive(Serialize)]
struct FakeToken {
    access_token: &'static str,
    token_type: &'static str,
    expires_in: u32,
}

fn dummy_service_account_json(oauth_server: &str) -> serde_json::Value {
    let token_uri = format!("{oauth_server}{AUTH_TOKEN_PATH}");
    json!({
        "type": "service_account",
        "project_id": "dummy",
        "private_key_id": "dummy",
        "private_key": include_str!("fixtures/bigquery_test_key.pem"),
        "client_email": "dummy@developer.gserviceaccount.com",
        "client_id": "dummy",
        "auth_uri": format!("{oauth_server}/o/oauth2/auth"),
        "token_uri": token_uri,
        "auth_provider_x509_cert_url": format!("{oauth_server}/oauth2/v1/certs"),
        "client_x509_cert_url": format!("{oauth_server}/robot/v1/metadata/x509/dummy"),
    })
}

async fn mount_token_endpoint(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path(AUTH_TOKEN_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(FakeToken {
            access_token: "fake-token",
            token_type: "bearer",
            expires_in: 9_999_999,
        }))
        .mount(server)
        .await;
}

/// Mount the resumable-upload trio: initiate (POST → 200 + `Location` header
/// pointing back at the mock), the finalize PUT (200 + a DONE `Job`), and the
/// `jobs.get` poll (DONE). NDJSON native loads stream into one such session,
/// finalized in `flush`. The initiate POST body carries the load-job JSON
/// (schema, write disposition) that the tests assert on.
async fn mount_resumable(server: &MockServer, session_path: &str, job_id: &str) {
    let session_uri = format!("{}{session_path}", server.uri());
    Mock::given(method("POST"))
        .and(path(format!(
            "/upload/bigquery/v2/projects/{PROJECT_ID}/jobs"
        )))
        .and(query_param("uploadType", "resumable"))
        .respond_with(ResponseTemplate::new(200).insert_header("location", session_uri.as_str()))
        .mount(server)
        .await;
    Mock::given(method("PUT"))
        .and(path(session_path.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobReference": {"projectId": PROJECT_ID, "jobId": job_id},
            "status": {"state": "DONE"}
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/jobs/{job_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobReference": {"projectId": PROJECT_ID, "jobId": job_id},
            "status": {"state": "DONE"},
            "statistics": {"load": {"outputRows": "0"}}
        })))
        .mount(server)
        .await;
}

async fn build_sink(
    server: &MockServer,
    config: BigQuerySinkConfig,
) -> (BigQuerySink, tempfile::NamedTempFile) {
    let sa_file = tempfile::NamedTempFile::new().expect("sa tempfile");
    std::fs::write(
        sa_file.path(),
        serde_json::to_string_pretty(&dummy_service_account_json(&server.uri())).unwrap(),
    )
    .expect("write sa");
    let client = ClientBuilder::new()
        .with_auth_base_url(format!("{}{AUTH_SCOPE_BASE}", server.uri()))
        .with_v2_base_url(server.uri())
        .build_from_service_account_key_file(sa_file.path().to_str().unwrap())
        .await
        .expect("build client");
    (BigQuerySink::from_parts(config, client), sa_file)
}

fn native_config(server: &MockServer) -> BigQuerySinkConfig {
    let mut c = BigQuerySinkConfig::new(
        PROJECT_ID,
        DATASET_ID,
        TABLE_ID,
        BigQueryCredentials::ServiceAccountKey {
            json: serde_json::to_string(&dummy_service_account_json(&server.uri())).unwrap(),
        },
    );
    c.upload_base_url = Some(server.uri());
    c
}

/// The concatenated bodies of every multipart upload POST.
async fn upload_bodies(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path().contains("/upload/bigquery"))
        .map(|r| String::from_utf8_lossy(&r.body).to_string())
        .collect()
}

#[tokio::test]
async fn load_native_ndjson_streams_session_with_explicit_string_schema() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-1", "job-native-1").await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;

    let batch = NativeBatch::bytes(
        NativeFormat::NdJson,
        b"{\"Id\":\"1\",\"Amount\":\"9\"}\n{\"Id\":\"2\",\"Amount\":\"x\"}\n".to_vec(),
    )
    .with_records(Some(2));
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };
    // The batch feeds the resumable session; the count is the source's row count
    // (the single load job completes at flush, like the Value media-load path).
    let n = sink
        .load_native(batch, "p::row", ctx)
        .await
        .expect("feed ok");
    assert_eq!(n, 2);
    sink.flush().await.expect("flush finalizes the load");

    // The initiate POST body is the load-job JSON (schema + disposition).
    let body = upload_bodies(&server).await.join("\n");
    assert!(body.contains("NEWLINE_DELIMITED_JSON"), "{body:.400}");
    assert!(
        body.contains("\"autodetect\":false"),
        "autodetect must be off"
    );
    assert!(body.contains("\"WRITE_APPEND\""));
    // Explicit all-STRING schema for the payload's columns — stops autodetect from
    // mis-inferring a type and failing a later row.
    assert!(
        body.contains("\"name\":\"Id\",\"type\":\"STRING\""),
        "{body:.400}"
    );
    assert!(body.contains("\"name\":\"Amount\",\"type\":\"STRING\""));
}

/// `tables.get` on the target: `Some(fields)` → the table exists with that
/// schema; `None` → 404, the table does not exist yet.
async fn mount_target(server: &MockServer, fields: Option<serde_json::Value>) {
    let response = match fields {
        Some(fields) => ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tableReference": {
                "projectId": PROJECT_ID, "datasetId": DATASET_ID, "tableId": TABLE_ID
            },
            "schema": { "fields": fields }
        })),
        None => ResponseTemplate::new(404).set_body_json(serde_json::json!({
            "error": {"code": 404, "message": "Not found: Table",
                      "errors": [{"reason": "notFound", "message": "Not found: Table"}]}
        })),
    };
    Mock::given(method("GET"))
        .and(path(format!(
            "/projects/{PROJECT_ID}/datasets/{DATASET_ID}/tables/{TABLE_ID}"
        )))
        .respond_with(response)
        .mount(server)
        .await;
}

struct NativeOverwriteSource {
    rows: bool,
    fail: bool,
}

#[async_trait]
impl Source for NativeOverwriteSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        panic!("expected native transfer")
    }

    fn state_key(&self) -> Option<String> {
        Some("native-overwrite".into())
    }

    fn native_output_formats(&self) -> &'static [NativeFormat] {
        &[NativeFormat::NdJson]
    }

    fn stream_native<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        format: NativeFormat,
        _: usize,
    ) -> Pin<Box<dyn futures::Stream<Item = Result<NativeBatch, FaucetError>> + Send + 'a>> {
        assert_eq!(format, NativeFormat::NdJson);
        let mut batches = vec![Ok(NativeBatch {
            format,
            payload: NativePayload::Stream(Box::pin(futures::stream::empty())),
            csv: Default::default(),
            records: None,
            bookmark: None,
        })];
        if self.rows {
            batches.extend([
                Ok(NativeBatch::bytes(format, b"{\"Id\":1}\n".to_vec())),
                Ok(NativeBatch::bytes(format, br#"{"Id":2}"#.to_vec())),
            ]);
        }
        batches.push(Ok(
            NativeBatch::bytes(format, Vec::new()).with_bookmark(Some(json!(7)))
        ));
        if self.fail {
            batches.push(Err(FaucetError::Source("locator failed".into())));
        }
        Box::pin(futures::stream::iter(batches))
    }
}

#[tokio::test]
async fn native_overwrite_replaces_once_after_empty_locator_batches() {
    for rows in [false, true] {
        for fail in [false, true] {
            let server = MockServer::start().await;
            mount_token_endpoint(&server).await;
            mount_target(&server, Some(json!([{"name": "Id", "type": "INTEGER"}]))).await;
            mount_resumable(&server, "/session/native-overwrite", "native-overwrite").await;
            Mock::given(method("POST"))
                .and(path(format!("/projects/{PROJECT_ID}/queries")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "kind": "bigquery#queryResponse",
                    "jobComplete": true,
                    "jobReference": {"projectId": PROJECT_ID, "jobId": "native-overwrite"}
                })))
                .expect(u64::from(!rows && !fail))
                .mount(&server)
                .await;
            let mut config = native_config(&server);
            config.write.write_mode = WriteMode::Overwrite;
            let (sink, _sa) = build_sink(&server, config).await;
            let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
            let source = NativeOverwriteSource { rows, fail };
            let result = Pipeline::new(&source, &sink)
                .with_state_store(store.clone())
                .run()
                .await;

            if fail {
                assert!(result.unwrap_err().to_string().contains("locator failed"));
                assert_eq!(store.get("native-overwrite").await.unwrap(), None);
            } else {
                let result = result.unwrap();
                assert_eq!(result.records_written, if rows { 2 } else { 0 });
                assert_eq!(result.bookmark, Some(json!(7)));
                assert_eq!(
                    store
                        .get("native-overwrite")
                        .await
                        .unwrap()
                        .map(|value| peel_versioned(&value)),
                    Some(json!(7))
                );
            }

            let bodies = upload_bodies(&server).await;
            assert_eq!(bodies.len(), usize::from(rows));
            if rows {
                assert!(bodies[0].contains("\"WRITE_TRUNCATE\""), "{bodies:?}");
            }

            let requests = server.received_requests().await.unwrap();
            let finalizations = requests
                .iter()
                .filter(|r| r.url.path() == "/session/native-overwrite")
                .count();
            assert_eq!(finalizations, usize::from(rows && !fail));
            if !rows && !fail {
                let query = requests
                    .iter()
                    .find(|r| r.url.path().ends_with("/queries"))
                    .unwrap();
                let body: Value = serde_json::from_slice(&query.body).unwrap();
                assert_eq!(body["query"], "TRUNCATE TABLE `p.d.t`");
            }
        }
    }
}

/// SQL-35: an overwrite into an existing table loads with that table's own
/// schema, so the refresh keeps its types, modes and descriptions; unknown
/// fields fail the load instead of being dropped.
#[tokio::test]
async fn load_native_overwrite_keeps_an_existing_tables_schema() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_resumable(&server, "/session/native-keep", "job-native-keep").await;
    mount_target(
        &server,
        Some(serde_json::json!([
            {"name": "Id", "type": "INTEGER", "mode": "REQUIRED", "description": "key"}
        ])),
    )
    .await;
    let mut config = native_config(&server);
    config.write.write_mode = WriteMode::Overwrite;
    let (sink, _sa) = build_sink(&server, config).await;
    sink.load_native(
        NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"1\"}\n".to_vec())
            .with_records(Some(1)),
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Overwrite,
            first_batch: true,
        },
    )
    .await
    .expect("feed");
    sink.flush().await.expect("flush");
    let body = upload_bodies(&server).await.join("\n");
    assert!(body.contains("\"WRITE_TRUNCATE\""), "{body}");
    assert!(
        body.contains("\"type\":\"INTEGER\"") && body.contains("\"description\":\"key\""),
        "the table's own schema, not an all-STRING one: {body}"
    );
    assert!(body.contains("\"ignoreUnknownValues\":false"), "{body}");
}

#[tokio::test]
async fn load_native_overwrite_first_batch_truncates_once_per_object() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_resumable(&server, "/session/native-2", "job-native-2").await;
    mount_target(&server, None).await;
    let mut config = native_config(&server);
    config.write.write_mode = WriteMode::Overwrite;
    let (sink, _sa) = build_sink(&server, config).await;

    // First batch opens the session WRITE_TRUNCATE; a second batch appends into the
    // SAME session — so the whole object is one atomic truncating load.
    sink.load_native(
        NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"1\"}\n".to_vec())
            .with_records(Some(1)),
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Overwrite,
            first_batch: true,
        },
    )
    .await
    .expect("feed 1");
    sink.load_native(
        NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"2\"}\n".to_vec())
            .with_records(Some(1)),
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Overwrite,
            first_batch: false,
        },
    )
    .await
    .expect("feed 2");
    sink.flush().await.expect("flush");

    let bodies = upload_bodies(&server).await;
    // Exactly one initiate (one session/load job for the object), truncating.
    assert_eq!(bodies.len(), 1, "one load job per object: {bodies:?}");
    assert!(bodies[0].contains("\"WRITE_TRUNCATE\""), "{}", bodies[0]);
    assert!(
        bodies[0].contains("\"name\":\"Id\",\"type\":\"STRING\""),
        "a missing table falls back to the inferred schema: {}",
        bodies[0]
    );
}

#[tokio::test]
async fn load_native_streaming_payload_feeds_session_chunk_by_chunk() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-3", "job-native-3").await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;

    // A multi-chunk NDJSON stream — load_native must never buffer the whole thing.
    let chunks: Vec<Result<Vec<u8>, faucet_core::FaucetError>> = vec![
        Ok(b"{\"Id\":\"1\"}\n{\"Id\":\"2\"}\n".to_vec()),
        Ok(b"{\"Id\":\"3\"}\n".to_vec()),
    ];
    let batch = NativeBatch {
        format: NativeFormat::NdJson,
        payload: NativePayload::Stream(Box::pin(futures::stream::iter(chunks))),
        csv: faucet_core::CsvDialect::default(),
        records: None,
        bookmark: None,
    };
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };
    // Row count is the NDJSON line count across all chunks.
    let n = sink
        .load_native(batch, "p::row", ctx)
        .await
        .expect("stream feed ok");
    assert_eq!(n, 3);
    sink.flush().await.expect("flush finalizes");

    let body = upload_bodies(&server).await.join("\n");
    // One session opened, schema derived from the first chunk's first line.
    assert!(
        body.contains("\"name\":\"Id\",\"type\":\"STRING\""),
        "{body:.400}"
    );
    assert!(body.contains("\"autodetect\":false"));
}

#[tokio::test]
async fn load_native_empty_payload_is_a_noop() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    // Nothing mounted — an empty batch must not open a session or POST anything.
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };
    let n = sink
        .load_native(
            NativeBatch::bytes(NativeFormat::NdJson, Vec::new()),
            "s",
            ctx,
        )
        .await
        .expect("empty ok");
    assert_eq!(n, 0);
    assert!(upload_bodies(&server).await.is_empty());
}

// ── Capability advertisement (#633) ──────────────────────────────────────────

/// A capability set is only honest if it matches what `load_native` can
/// actually deliver: NDJSON feeds ONE resumable session finalized by the
/// terminal flush (so it satisfies the atomic-overwrite contract), while CSV
/// runs a discrete load job per batch (so a multi-batch overwrite would be
/// truncate + partial appends — hence append-only).
#[tokio::test]
async fn native_capabilities_scope_overwrite_to_ndjson_only() {
    use faucet_core::{NativeFormat, Sink as _, WriteMode};
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    let (sink, _guard) = build_sink(&server, native_config(&server)).await;

    let caps = sink.native_load_capabilities();
    assert_eq!(caps.len(), 2, "NDJSON + CSV");
    let nd = caps
        .iter()
        .find(|c| c.format == NativeFormat::NdJson)
        .expect("ndjson capability");
    assert_eq!(nd.mechanism, "bigquery-load-job");
    assert_eq!(nd.write_modes, &[WriteMode::Append, WriteMode::Overwrite]);
    let csv = caps
        .iter()
        .find(|c| c.format == NativeFormat::Csv)
        .expect("csv capability");
    assert_eq!(
        csv.write_modes,
        &[WriteMode::Append],
        "a per-batch-committing mechanism must not claim Overwrite"
    );
}

#[tokio::test]
async fn non_media_overwrite_uses_the_staged_path() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    let mut config = native_config(&server).with_media_load(false);
    config.write.write_mode = WriteMode::Overwrite;
    let (sink, _sa) = build_sink(&server, config).await;
    for capability in sink.native_load_capabilities() {
        assert_eq!(capability.write_modes, &[WriteMode::Append]);
    }
}

/// Upsert/delete need per-row keys, which raw bytes never carry — the sink must
/// advertise nothing rather than let the planner append duplicates.
#[tokio::test]
async fn native_capabilities_are_withdrawn_for_keyed_write_modes() {
    use faucet_core::Sink as _;
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;

    for mode in ["upsert", "delete"] {
        let mut cfg = native_config(&server);
        cfg.write = serde_json::from_value(serde_json::json!({
            "write_mode": mode,
            "key": ["id"]
        }))
        .unwrap();
        let (sink, _guard) = build_sink(&server, cfg).await;
        assert!(
            sink.native_load_capabilities().is_empty(),
            "{mode} must not advertise a byte-load path"
        );
    }
}

/// An empty payload is a successful no-op: sources emit a trailing empty batch
/// to carry the final bookmark, and an error here would break bookmark
/// persistence (the contract documented on `Sink::load_native`).
#[tokio::test]
async fn load_native_empty_payload_is_a_no_op() {
    use faucet_core::{NativeBatch, NativeFormat, NativeLoadContext, Sink as _, WriteMode};
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    let (sink, _guard) = build_sink(&server, native_config(&server)).await;
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };
    for format in [NativeFormat::NdJson, NativeFormat::Csv] {
        let rows = sink
            .load_native(NativeBatch::bytes(format, Vec::new()), "scope", ctx)
            .await
            .expect("empty payload must not error");
        assert_eq!(rows, 0);
    }
    assert!(
        upload_bodies(&server).await.is_empty(),
        "no upload for an empty batch"
    );
}

/// An unsupported (format, payload) pair is a typed sink error rather than a
/// silent zero-row success.
#[tokio::test]
async fn load_native_rejects_an_unsupported_format() {
    use faucet_core::{NativeBatch, NativeFormat, NativeLoadContext, Sink as _, WriteMode};
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    let (sink, _guard) = build_sink(&server, native_config(&server)).await;
    let err = sink
        .load_native(
            NativeBatch::bytes(NativeFormat::Parquet, b"PAR1".to_vec()),
            "scope",
            NativeLoadContext {
                write_mode: WriteMode::Append,
                first_batch: true,
            },
        )
        .await
        .expect_err("parquet is not a load_native format here");
    assert!(err.to_string().contains("unsupported format"), "{err}");
}

/// SQL-36: once a mid-run flush committed the native append load, later
/// NDJSON batches — whole buffers and streams split mid-line — stream through
/// `insertAll` rather than opening one load job per page.
#[tokio::test]
async fn load_native_appends_after_a_flush_stream_rows() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-4", "job-native-4").await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/projects/{PROJECT_ID}/datasets/{DATASET_ID}/tables/{TABLE_ID}/insertAll"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let ctx = || NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };

    let first = NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"1\"}\n".to_vec());
    sink.load_native(first, "p::row", ctx())
        .await
        .expect("page 1");
    sink.flush().await.expect("flush 1");

    let second = NativeBatch::bytes(
        NativeFormat::NdJson,
        b"{\"Id\":\"2\"}\n\n{\"Id\":\"3\"}\n".to_vec(),
    );
    let n = sink
        .load_native(second, "p::row", ctx())
        .await
        .expect("page 2");
    assert_eq!(n, 2);

    let chunks: Vec<Result<Vec<u8>, faucet_core::FaucetError>> = vec![
        Ok(b"{\"Id\":\"4\"}\n{\"I".to_vec()),
        Ok(b"d\":\"5\"}\n{\"Id\":\"6\"}".to_vec()),
        Ok(b"\n".to_vec()),
    ];
    let third = NativeBatch {
        format: NativeFormat::NdJson,
        payload: NativePayload::Stream(Box::pin(futures::stream::iter(chunks))),
        csv: faucet_core::CsvDialect::default(),
        records: None,
        bookmark: None,
    };
    let n = sink
        .load_native(third, "p::row", ctx())
        .await
        .expect("page 3");
    assert_eq!(n, 3);
    sink.flush().await.expect("flush 2");

    assert_eq!(
        upload_bodies(&server).await.len(),
        1,
        "one load job for the run"
    );
    let inserts: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path().ends_with("/insertAll"))
        .map(|r| gunzip(&r.body))
        .collect();
    let all = inserts.join("\n");
    for id in ["2", "3", "4", "5", "6"] {
        assert!(
            all.contains(&format!("\"Id\":\"{id}\"")),
            "{id} missing: {all}"
        );
    }
}

/// A malformed NDJSON line on the streamed path is an error, not a silent drop.
#[tokio::test]
async fn load_native_streamed_rows_reject_malformed_ndjson() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-5", "job-native-5").await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Append,
        first_batch: true,
    };
    let first = NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"1\"}\n".to_vec());
    sink.load_native(first, "p::row", ctx)
        .await
        .expect("page 1");
    sink.flush().await.expect("flush");
    let bad = NativeBatch::bytes(NativeFormat::NdJson, b"{not json}\n".to_vec());
    let err = sink
        .load_native(bad, "p::row", ctx)
        .await
        .expect_err("malformed line");
    assert!(err.to_string().contains("invalid NDJSON"), "{err}");
}

fn gunzip(bytes: &[u8]) -> String {
    use std::io::Read;
    let mut d = flate2::read::GzDecoder::new(bytes);
    let mut s = String::new();
    d.read_to_string(&mut s).expect("gunzip");
    s
}

/// A job-JSON body from a multipart load POST (the part before the media).
async fn multipart_job_bodies(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| {
            r.url
                .query()
                .is_some_and(|q| q.contains("uploadType=multipart"))
        })
        .map(|r| String::from_utf8_lossy(&r.body).to_string())
        .collect()
}

/// SQL-35: a truncating native CSV load into a missing table infers its
/// all-STRING schema from the header.
#[tokio::test]
async fn load_native_csv_overwrite_infers_a_missing_tables_schema() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/upload/bigquery/v2/projects/{PROJECT_ID}/jobs"
        )))
        .and(query_param("uploadType", "multipart"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-csv"},
            "status": {"state": "DONE"}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/jobs/job-csv")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-csv"},
            "status": {"state": "DONE"}
        })))
        .mount(&server)
        .await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let mut batch =
        NativeBatch::bytes(NativeFormat::Csv, b"Col1,Col2\n1,2\n".to_vec()).with_records(Some(1));
    batch.csv.has_header = true;
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Overwrite,
        first_batch: true,
    };
    sink.load_native(batch, "p::row", ctx)
        .await
        .expect("csv load");
    let body = multipart_job_bodies(&server).await.join("\n");
    assert!(body.contains("WRITE_TRUNCATE"), "{body:.600}");
    assert!(body.contains("\"name\":\"Col1\""), "{body:.600}");
}

/// SQL-35: a streamed truncating NDJSON load into a missing table infers its
/// schema from the first chunk.
#[tokio::test]
async fn load_native_streamed_overwrite_infers_a_missing_tables_schema() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-6", "job-native-6").await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let chunks: Vec<Result<Vec<u8>, faucet_core::FaucetError>> = vec![
        Ok(b"{\"Id\":\"1\"}\n".to_vec()),
        Ok(b"{\"Id\":\"2\"}\n".to_vec()),
    ];
    let batch = NativeBatch {
        format: NativeFormat::NdJson,
        payload: NativePayload::Stream(Box::pin(futures::stream::iter(chunks))),
        csv: faucet_core::CsvDialect::default(),
        records: None,
        bookmark: None,
    };
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Overwrite,
        first_batch: true,
    };
    assert_eq!(
        sink.load_native(batch, "p::row", ctx).await.expect("load"),
        2
    );
    let body = upload_bodies(&server).await.join("\n");
    assert!(body.contains("WRITE_TRUNCATE"), "{body:.400}");
    assert!(
        body.contains("\"name\":\"Id\",\"type\":\"STRING\""),
        "{body:.400}"
    );
}

/// SQL-134: an append into an existing typed table loads with that table's own
/// schema, not an all-STRING one BigQuery would refuse as a mismatch.
#[tokio::test]
async fn load_native_append_into_a_typed_table_keeps_its_schema() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_resumable(&server, "/session/native-typed", "job-native-typed").await;
    mount_target(
        &server,
        Some(serde_json::json!([{"name": "Id", "type": "INTEGER", "mode": "NULLABLE"}])),
    )
    .await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    sink.load_native(
        NativeBatch::bytes(NativeFormat::NdJson, b"{\"Id\":\"1\"}\n".to_vec())
            .with_records(Some(1)),
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Append,
            first_batch: true,
        },
    )
    .await
    .expect("feed");
    sink.flush().await.expect("flush");
    let body = upload_bodies(&server).await.join("\n");
    assert!(body.contains("\"WRITE_APPEND\""), "{body}");
    assert!(body.contains("\"type\":\"INTEGER\""), "{body}");
    assert!(!body.contains("\"type\":\"STRING\""), "{body}");
}

/// SQL-126: the sink's explicit `schema` types the native load, and
/// `create_table: false` makes the load `CREATE_NEVER` so it cannot create the
/// table the config says must already exist.
#[tokio::test]
async fn load_native_uses_the_explicit_schema_and_honours_create_table_false() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_resumable(&server, "/session/native-explicit", "job-native-explicit").await;
    mount_target(&server, None).await;
    let mut config = native_config(&server);
    config.create_table = false;
    config.schema = Some(json!({
        "type": "object",
        "properties": {
            "Id": {"type": "integer"},
            "When": {"type": "string", "format": "date"},
            "Total": {"type": "string", "format": "decimal"}
        }
    }));
    let (sink, _sa) = build_sink(&server, config).await;
    sink.load_native(
        NativeBatch::bytes(
            NativeFormat::NdJson,
            b"{\"Id\":\"1\",\"When\":\"2024-01-01\"}\n".to_vec(),
        )
        .with_records(Some(1)),
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Append,
            first_batch: true,
        },
    )
    .await
    .expect("feed");
    sink.flush().await.expect("flush");
    let body = upload_bodies(&server).await.join("\n");
    assert!(
        body.contains("\"createDisposition\":\"CREATE_NEVER\""),
        "{body}"
    );
    assert!(
        body.contains("\"name\":\"Id\",\"type\":\"INTEGER\"")
            && body.contains("\"name\":\"When\",\"type\":\"DATE\"")
            && body.contains("\"name\":\"Total\",\"type\":\"BIGNUMERIC\""),
        "{body}"
    );
}

/// An HTTP server that reads each request whole, then answers a `200` that
/// announces 64 body bytes, sends three and closes the connection.
async fn truncating_server() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                loop {
                    let n = match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(h) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..h]).to_ascii_lowercase();
                        let len = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if buf.len() >= h + 4 + len {
                            break;
                        }
                    }
                }
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 64\r\n\r\nabc")
                    .await;
                let _ = socket.shutdown().await;
            });
        }
    });
    format!("http://{addr}")
}

/// A truncating native CSV load whose media upload goes to `upload_base`.
async fn csv_overwrite_against(upload_base: String) -> faucet_core::FaucetError {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    let mut config = native_config(&server);
    config.upload_base_url = Some(upload_base);
    let (sink, _sa) = build_sink(&server, config).await;
    let mut batch =
        NativeBatch::bytes(NativeFormat::Csv, b"Col1,Col2\n1,2\n".to_vec()).with_records(Some(1));
    batch.csv.has_header = true;
    sink.load_native(
        batch,
        "p::row",
        NativeLoadContext {
            write_mode: WriteMode::Overwrite,
            first_batch: true,
        },
    )
    .await
    .expect_err("the media upload fails")
}

#[tokio::test]
async fn a_media_upload_that_cannot_connect_fails_the_load() {
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", dead.local_addr().unwrap());
    drop(dead);
    let err = csv_overwrite_against(base).await;
    assert!(
        err.to_string().contains("media load upload failed"),
        "{err}"
    );
}

#[tokio::test]
async fn a_media_upload_response_cut_short_fails_the_load() {
    let err = csv_overwrite_against(truncating_server().await).await;
    assert!(
        err.to_string().contains("media load: read response"),
        "{err}"
    );
}

/// A scoped or grouped overwrite must not take the byte path: it truncates the
/// whole table and never runs the staged commit that honours the scope.
#[tokio::test]
async fn scoped_and_grouped_overwrites_withdraw_native_overwrite() {
    use faucet_core::OverwriteScope;
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    for grouped in [false, true] {
        let mut cfg = native_config(&server);
        cfg.write.write_mode = WriteMode::Overwrite;
        if grouped {
            cfg.overwrite_staging = true;
        } else {
            cfg.scope = Some(OverwriteScope::Window {
                column: "dt".into(),
                from: serde_json::json!("2026-10-20"),
                to: serde_json::json!("2026-10-21"),
            });
        }
        let (sink, _guard) = build_sink(&server, cfg).await;
        for cap in sink.native_load_capabilities() {
            assert_eq!(
                cap.write_modes,
                &[WriteMode::Append],
                "{:?} must not claim Overwrite (grouped: {grouped})",
                cap.format
            );
        }
        let err = sink
            .load_native(
                NativeBatch::bytes(NativeFormat::NdJson, b"{\"id\":1}\n".to_vec())
                    .with_records(Some(1)),
                "p::row",
                NativeLoadContext {
                    write_mode: WriteMode::Overwrite,
                    first_batch: true,
                },
            )
            .await
            .expect_err("a scoped/grouped byte overwrite is refused");
        assert!(err.to_string().contains("native byte path"), "{err}");
    }
    assert!(
        upload_bodies(&server).await.is_empty(),
        "nothing was loaded"
    );
}

async fn mount_csv_job(server: &MockServer, output_rows: Option<&str>) {
    let mut done = json!({
        "jobReference": {"projectId": PROJECT_ID, "jobId": "job-csvq"},
        "status": {"state": "DONE"}
    });
    if let Some(n) = output_rows {
        done["statistics"] = json!({"load": {"outputRows": n}});
    }
    Mock::given(method("POST"))
        .and(path(format!(
            "/upload/bigquery/v2/projects/{PROJECT_ID}/jobs"
        )))
        .and(query_param("uploadType", "multipart"))
        .respond_with(ResponseTemplate::new(200).set_body_json(done.clone()))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/jobs/job-csvq")))
        .respond_with(ResponseTemplate::new(200).set_body_json(done))
        .mount(server)
        .await;
}

/// A quoted CSV header names its columns without the quotes, and the row
/// count is the load job's `outputRows` when the batch carries none.
#[tokio::test]
async fn load_native_csv_reads_a_quoted_header_and_counts_loaded_rows() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_csv_job(&server, Some("2")).await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let mut batch = NativeBatch::bytes(
        NativeFormat::Csv,
        b"\"id\",\"full, name\"\n1,\"a, b\"\n2,c\n".to_vec(),
    );
    batch.csv.has_header = true;
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Overwrite,
        first_batch: true,
    };
    let n = sink
        .load_native(batch, "p::row", ctx)
        .await
        .expect("csv load");
    assert_eq!(n, 2);
    let body = multipart_job_bodies(&server).await.join("\n");
    assert!(body.contains("\"name\":\"id\""), "{body:.600}");
    assert!(body.contains("\"name\":\"full, name\""), "{body:.600}");
}

/// A streamed NDJSON payload whose last record has no closing newline still
/// counts that record.
#[tokio::test]
async fn load_native_stream_counts_an_unterminated_last_record() {
    let server = MockServer::start().await;
    mount_token_endpoint(&server).await;
    mount_target(&server, None).await;
    mount_resumable(&server, "/session/native-open", "job-native-open").await;
    let (sink, _sa) = build_sink(&server, native_config(&server)).await;
    let chunks: Vec<Result<Vec<u8>, faucet_core::FaucetError>> = vec![
        Ok(b"{\"Id\":\"1\"}\n{\"Id\"".to_vec()),
        Ok(b":\"2\"}".to_vec()),
    ];
    let batch = NativeBatch {
        format: NativeFormat::NdJson,
        payload: NativePayload::Stream(Box::pin(futures::stream::iter(chunks))),
        csv: faucet_core::CsvDialect::default(),
        records: None,
        bookmark: None,
    };
    let ctx = NativeLoadContext {
        write_mode: WriteMode::Overwrite,
        first_batch: true,
    };
    let n = sink
        .load_native(batch, "p::row", ctx)
        .await
        .expect("stream feed ok");
    assert_eq!(n, 2);
}
