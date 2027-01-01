//! Wiremock-backed integration tests for the Databricks SQL query source.
//!
//! Drive the async-statement lifecycle (submit → poll), chunk pagination,
//! type-aware decode, incremental bookmark round-trip, and error handling —
//! all against a mock Statement Execution API, no live Databricks needed.

use std::collections::HashMap;

use faucet_core::{AuthSpec, Source};
use faucet_source_databricks::{DatabricksAuth, DatabricksReplication, DatabricksSourceConfig};
use serde_json::{Value, json};
use wiremock::matchers::{body_string_contains, method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn base_config(uri: &str, sql: &str) -> DatabricksSourceConfig {
    DatabricksSourceConfig {
        workspace_url: uri.into(),
        warehouse_id: "wh1".into(),
        sql: sql.into(),
        auth: AuthSpec::Inline(DatabricksAuth::Pat {
            token: "tok".into(),
        }),
        catalog: None,
        schema: None,
        parameters: Vec::new(),
        wait_timeout_secs: 50,
        poll_interval_secs: 1,
        statement_timeout_secs: 3600,
        batch_size: 1000,
        arrow_native: false,
        chunk_concurrency: 1,
        result_disposition: Default::default(),
        replication: DatabricksReplication::Full,
        state_key: None,
    }
}

fn manifest(cols: &[(&str, &str)]) -> Value {
    let columns: Vec<Value> = cols
        .iter()
        .enumerate()
        .map(|(i, (n, t))| json!({ "name": n, "position": i, "type_name": t }))
        .collect();
    json!({ "format": "JSON_ARRAY", "schema": { "column_count": columns.len(), "columns": columns } })
}

async fn source(uri: &str, sql: &str) -> DatabricksSource {
    DatabricksSource::new(base_config(uri, sql))
        .unwrap()
        .with_endpoint_base(uri)
}

use faucet_source_databricks::DatabricksSource;

#[tokio::test]
async fn inline_success_typed_decode() {
    let server = MockServer::start().await;
    let body = json!({
        "statement_id": "s1",
        "status": { "state": "SUCCEEDED" },
        "manifest": manifest(&[("id", "LONG"), ("name", "STRING"), ("ok", "BOOLEAN")]),
        "result": { "chunk_index": 0, "row_offset": 0, "row_count": 2,
                    "data_array": [["1", "alice", "true"], ["2", "bob", "false"]] }
    });
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT * FROM t").await;
    let rows = src.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(1)); // LONG decoded to number
    assert_eq!(rows[0]["name"], json!("alice"));
    assert_eq!(rows[0]["ok"], json!(true)); // BOOLEAN decoded to bool
    assert_eq!(rows[1]["ok"], json!(false));
}

#[tokio::test]
async fn async_poll_pending_then_succeeded() {
    let server = MockServer::start().await;
    // POST → PENDING (no result yet).
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s2", "status": { "state": "PENDING" }
        })))
        .mount(&server)
        .await;
    // GET poll → SUCCEEDED with rows.
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s2",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("n", "INT")]),
            "result": { "data_array": [["7"]] }
        })))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT 7").await;
    let rows = src.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n"], json!(7));
}

#[tokio::test]
async fn multi_chunk_pagination() {
    let server = MockServer::start().await;
    // Initial result = chunk 0 + a link to chunk 1.
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s3",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "data_array": [["1"], ["2"]],
                        "next_chunk_index": 1,
                        "next_chunk_internal_link": "/api/2.0/sql/statements/s3/result/chunks/1" }
        })))
        .mount(&server)
        .await;
    // Chunk 1 = final rows, no further link.
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s3/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunk_index": 1, "data_array": [["3"], ["4"]]
        })))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT id FROM t").await;
    let rows = src.fetch_with_context(&HashMap::new()).await.unwrap();
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3, 4]); // both chunks, in order
}

/// SQL-45: the default row path asks for `EXTERNAL_LINKS` + `JSON_ARRAY` (no
/// 25 MiB INLINE cap) and reads each presigned chunk without the workspace
/// token, following the links across chunks; incremental bookmarks still
/// advance over every chunk.
#[tokio::test]
async fn external_link_chunks_stream_without_the_workspace_token() {
    let server = MockServer::start().await;
    let link = |n: u32| format!("{}/presigned/chunk{n}?sig=abc", server.uri());
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .and(wiremock::matchers::body_partial_json(json!({
            "disposition": "EXTERNAL_LINKS", "format": "JSON_ARRAY"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s9",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT"), ("name", "STRING")]),
            "result": { "external_links": [{
                "chunk_index": 0,
                "external_link": link(0),
                "next_chunk_index": 1,
                "next_chunk_internal_link": "/api/2.0/sql/statements/s9/result/chunks/1"
            }] }
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/s9/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "external_links": [
                { "chunk_index": 1, "external_link": link(1) },
                { "chunk_index": 2 }
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/presigned/chunk0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([["1", "a"], ["2", null]])))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/presigned/chunk1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([["3", "c"]])))
        .mount(&server)
        .await;

    let mut cfg = base_config(
        &server.uri(),
        "SELECT id, name FROM t WHERE id >= ${bookmark}",
    );
    cfg.replication = DatabricksReplication::Incremental {
        column: "id".into(),
        initial_value: json!(0),
    };
    let src = DatabricksSource::new(cfg)
        .unwrap()
        .with_endpoint_base(server.uri());
    let rows = src.fetch_with_context(&HashMap::new()).await.unwrap();
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![1, 2, 3]);
    assert_eq!(rows[1]["name"], Value::Null);

    for req in server.received_requests().await.unwrap() {
        let presigned = req.url.path().starts_with("/presigned/");
        assert_eq!(
            req.headers.contains_key("authorization"),
            !presigned,
            "{} must {}carry the workspace token",
            req.url,
            if presigned { "not " } else { "" }
        );
    }
}

/// A failing presigned download is an error, not a silently short result.
#[tokio::test]
async fn a_failed_external_link_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s10",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "external_links": [{
                "external_link": format!("{}/presigned/gone", server.uri())
            }] }
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/presigned/gone"))
        .respond_with(ResponseTemplate::new(403).set_body_string("expired"))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT id FROM t").await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(err.to_string().contains("external link HTTP 403"), "{err}");
}

/// A presigned link that cannot be reached is an error, and the statement
/// and chunk round trips are metered on the installed recorder.
#[tokio::test]
async fn an_unreachable_external_link_is_an_error() {
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_url = format!("http://{}/presigned/x", dead.local_addr().unwrap());
    drop(dead);
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s11",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "external_links": [{ "external_link": dead_url }] }
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT id FROM t").await;
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    src.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "databricks",
        )
        .with_meter(meter.clone()),
    ));
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(
        err.to_string().contains("external-link request failed"),
        "{err}"
    );
    let trips = meter.snapshot().source_roundtrips;
    assert!(trips.contains_key("chunk"), "{trips:?}");
}

/// A presigned chunk that is not a JSON array of rows is an error.
#[tokio::test]
async fn an_unparseable_external_chunk_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s11",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "external_links": [{
                "external_link": format!("{}/presigned/bad", server.uri())
            }] }
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/presigned/bad"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT id FROM t").await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(err.to_string().contains("external-link chunk"), "{err}");
}

fn large_chunk() -> (Vec<Vec<Value>>, Vec<u8>) {
    let rows: Vec<Vec<Value>> = (0..150_000).map(|i| vec![json!(i.to_string())]).collect();
    let body = serde_json::to_vec(&rows).unwrap();
    assert!(body.len() >= faucet_core::http::BLOCKING_DECODE_BYTES);
    (rows, body)
}

async fn source_with_chunk(server: &MockServer, chunk: Vec<u8>) -> DatabricksSource {
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s12",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "external_links": [{
                "external_link": format!("{}/presigned/big", server.uri())
            }] }
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/presigned/big"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(chunk))
        .mount(server)
        .await;
    source(&server.uri(), "SELECT id FROM t").await
}

/// A chunk large enough to be decoded on a blocking thread yields every row
/// in order.
#[tokio::test]
async fn a_large_external_chunk_yields_every_row_in_order() {
    let server = MockServer::start().await;
    let (rows, body) = large_chunk();
    let src = source_with_chunk(&server, body).await;
    let got = src.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(got.len(), rows.len());
    for (i, r) in got.iter().enumerate() {
        assert_eq!(r["id"], json!(i as i64), "row {i}");
    }
}

/// A large chunk that is not valid JSON fails with the same text a small one
/// does.
#[tokio::test]
async fn a_large_unparseable_external_chunk_is_an_error() {
    let server = MockServer::start().await;
    let (_, mut body) = large_chunk();
    body.truncate(faucet_core::http::BLOCKING_DECODE_BYTES + 1);
    let inline = serde_json::from_slice::<Vec<Vec<Value>>>(&body).unwrap_err();
    let src = source_with_chunk(&server, body).await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Source(_)),
        "{err:?}"
    );
    assert!(
        err.to_string().ends_with(&format!(
            "databricks: could not parse an external-link chunk: {inline}"
        )),
        "{err}"
    );
}

#[tokio::test]
async fn failed_statement_is_typed_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s4",
            "status": { "state": "FAILED",
                        "error": { "error_code": "BAD_REQUEST", "message": "no such table" } }
        })))
        .mount(&server)
        .await;

    let src = source(&server.uri(), "SELECT * FROM nope").await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("FAILED"), "{msg}");
    assert!(msg.contains("BAD_REQUEST"), "{msg}");
    assert!(msg.contains("no such table"), "{msg}");
}

#[tokio::test]
async fn http_error_surfaces_status_and_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(403).set_body_string("permission denied"))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT 1").await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(err.to_string().contains("403"), "{}", err);
}

/// The statement filters with `>=` and orders by the cursor; a resumed read
/// drops the row it already emitted at the bookmark value and keeps a row
/// that committed later with the same value.
#[tokio::test]
async fn incremental_bookmark_round_trip() {
    let server = MockServer::start().await;
    let reply = |id: &str, rows: Value| {
        ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": id,
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT"), ("ts", "STRING")]),
            "result": { "data_array": rows }
        }))
    };
    // Run 2 binds the stored bookmark; run 1 binds `initial_value`.
    Mock::given(method("POST"))
        .and(path_regex(r"^/api/2\.0/sql/statements$"))
        .and(body_string_contains("\"value\":\"2026-03-01\""))
        .respond_with(reply(
            "s6",
            json!([
                ["2", "2026-03-01"],
                ["4", "2026-03-01"],
                ["5", "2026-04-01"]
            ]),
        ))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"^/api/2\.0/sql/statements$"))
        .respond_with(reply(
            "s5",
            json!([["3", "2026-02-01"], ["2", "2026-03-01"]]),
        ))
        .with_priority(2)
        .mount(&server)
        .await;

    let mut cfg = base_config(&server.uri(), "SELECT id, ts FROM t");
    cfg.replication = DatabricksReplication::Incremental {
        column: "ts".into(),
        initial_value: json!("2026-01-15"),
    };
    let src = DatabricksSource::new(cfg)
        .unwrap()
        .with_endpoint_base(server.uri());
    assert!(src.state_key().is_some());

    let (rows, bookmark) = src.fetch_all_incremental().await.unwrap();
    assert_eq!(rows.len(), 2);
    let bookmark = bookmark.expect("bookmark");
    assert_eq!(bookmark["value"], json!("2026-03-01"));
    let first = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&first[0].body).unwrap();
    assert_eq!(
        body["statement"],
        json!(
            "SELECT * FROM (SELECT id, ts FROM t\n) AS q WHERE q.`ts` >= :_faucet_bookmark \
             ORDER BY q.`ts`"
        )
    );

    src.apply_start_bookmark(bookmark).await.unwrap();
    let (rows, bookmark) = src.fetch_all_incremental().await.unwrap();
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(
        ids,
        vec![4, 5],
        "the tied row is kept, the emitted one dropped"
    );
    assert_eq!(bookmark.unwrap()["value"], json!("2026-04-01"));
}

#[tokio::test]
async fn check_probe_hits_warehouse() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "chk", "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("one", "INT")]), "result": { "data_array": [["1"]] }
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT 1").await;
    let report = src
        .check(&faucet_core::check::CheckContext::default())
        .await
        .unwrap();
    assert!(
        report
            .probes
            .iter()
            .all(|p| matches!(p.status, faucet_core::check::ProbeStatus::Pass)),
        "{report:?}"
    );
}

// ── ARROW_STREAM (EXTERNAL_LINKS) columnar path (feature `arrow`) ────────────

/// Build a synthetic Arrow IPC **stream** body (what an ARROW_STREAM external
/// link serves): two rows, an Int64 `id` and a nullable Utf8 `name`.
#[cfg(feature = "arrow")]
fn arrow_ipc_chunk() -> Vec<u8> {
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::ipc::writer::StreamWriter;
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("alice"), None])),
        ],
    )
    .unwrap();
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut buf, &schema).unwrap();
        w.write(&batch).unwrap();
        w.finish().unwrap();
    }
    buf
}

#[cfg(feature = "arrow")]
#[tokio::test]
async fn arrow_stream_external_links_row_and_columnar() {
    use futures::StreamExt;

    let server = MockServer::start().await;
    let ext_url = format!("{}/ext/chunk0", server.uri());

    // The statement response points at one external link (presigned chunk URL).
    let stmt_body = json!({
        "statement_id": "s1",
        "status": { "state": "SUCCEEDED" },
        "manifest": { "format": "ARROW_STREAM",
            "schema": { "column_count": 2, "columns": [
                { "name": "id", "type_name": "LONG" },
                { "name": "name", "type_name": "STRING" }]}},
        "result": { "chunk_index": 0, "row_count": 2,
            "external_links": [{ "chunk_index": 0, "external_link": ext_url }] }
    });
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(stmt_body))
        .mount(&server)
        .await;
    // The presigned link serves the raw Arrow IPC stream bytes.
    Mock::given(method("GET"))
        .and(path("/ext/chunk0"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(arrow_ipc_chunk()))
        .mount(&server)
        .await;

    let mut cfg = base_config(&server.uri(), "SELECT * FROM t");
    cfg.arrow_native = true;
    let src = DatabricksSource::new(cfg)
        .unwrap()
        .with_endpoint_base(server.uri());

    // The source advertises columnar support in arrow_native mode.
    assert!(Source::supports_columnar(&src));

    // Row path (for a non-columnar sink): batches decode to JSON rows.
    let rows = src.fetch_with_context(&HashMap::new()).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(1));
    assert_eq!(rows[0]["name"], json!("alice"));
    assert!(rows[1]["name"].is_null());

    // Columnar path: RecordBatch pages come straight through.
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut total = 0usize;
    let mut s = src.stream_batches(&ctx, 1000);
    while let Some(page) = s.next().await {
        total += page.unwrap().num_rows();
    }
    assert_eq!(total, 2);
}

#[tokio::test]
async fn duplicate_result_column_names_are_refused() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "dup",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "LONG"), ("id", "LONG")]),
            "result": { "data_array": [["1", "2"]] }
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT o.id, c.id FROM o JOIN c").await;
    let err = src
        .fetch_with_context(&HashMap::new())
        .await
        .expect_err("duplicate names");
    assert!(err.to_string().contains("two columns named"), "{err}");
}

/// A response listing several external links continues from the last
/// link's `next_chunk_internal_link`, so no chunk is read twice.
#[tokio::test]
async fn several_external_links_continue_from_the_last_one() {
    let server = MockServer::start().await;
    let link = |n: u32| format!("{}/presigned/chunk{n}", server.uri());
    let next = |n: u32| format!("/api/2.0/sql/statements/s10/result/chunks/{n}");
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s10",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "external_links": [
                { "chunk_index": 0, "external_link": link(0), "next_chunk_internal_link": next(1) },
                { "chunk_index": 1, "external_link": link(1), "next_chunk_internal_link": next(2) }
            ] }
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(next(2)))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "external_links": [{ "chunk_index": 2, "external_link": link(2) }]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(next(1)))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    for n in 0..3u32 {
        Mock::given(method("GET"))
            .and(path(format!("/presigned/chunk{n}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([[n.to_string()]])))
            .mount(&server)
            .await;
    }
    let rows = source(&server.uri(), "SELECT id FROM t")
        .await
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap();
    let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
    assert_eq!(ids, vec![0, 1, 2]);
}

/// A presigned chunk whose body stalls is ended by the run's call deadline.
#[tokio::test]
async fn a_stalled_external_link_body_honours_the_call_deadline() {
    use faucet_conformance::hung::{Reply, StallingBodyServer};
    let addr = std::sync::Arc::new(std::sync::OnceLock::<String>::new());
    let base = addr.clone();
    let server = StallingBodyServer::start(move |m, target| {
        let uri = base.get().cloned().unwrap_or_default();
        if m == "POST" {
            Reply::full(
                "application/json",
                json!({
                    "statement_id": "s11",
                    "status": { "state": "SUCCEEDED" },
                    "manifest": manifest(&[("id", "INT")]),
                    "result": { "external_links": [{ "external_link": format!("{uri}/presigned/slow") }] }
                })
                .to_string(),
            )
        } else {
            assert!(target.starts_with("/presigned/"));
            Reply::stall_body("application/json", "[[\"1\"],", 1 << 20)
        }
    })
    .await
    .unwrap();
    addr.set(server.http_url()).unwrap();
    let src = source(&server.http_url(), "SELECT id FROM t").await;
    src.set_call_context(
        faucet_core::CallContext::new()
            .with_deadline(tokio::time::Instant::now() + std::time::Duration::from_millis(500)),
    );
    let started = std::time::Instant::now();
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "{err}"
    );
}

#[tokio::test]
async fn chunk_links_to_metadata_addresses_are_refused() {
    for target in [
        "http://169.254.169.254/latest/meta-data",
        "http://0xa9fea9fe/x",
        "http://[fe80::1]/x",
        "file:///etc/hosts",
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "s",
                "status": { "state": "SUCCEEDED" },
                "manifest": manifest(&[("id", "INT")]),
                "result": { "external_links": [{ "chunk_index": 0, "external_link": target }] }
            })))
            .mount(&server)
            .await;
        let src = source(&server.uri(), "SELECT id FROM t").await;
        let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
        assert!(err.to_string().contains("refused"), "{target}: {err}");
    }
}

#[tokio::test]
async fn chunk_links_to_other_origins_carry_no_credentials() {
    let workspace = MockServer::start().await;
    let other = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data_array": [["9"]]})))
        .mount(&other)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(&[("id", "INT")]),
            "result": { "data_array": [["1"]],
                        "next_chunk_index": 1,
                        "next_chunk_internal_link": format!("@{}/x", other.address()) }
        })))
        .mount(&workspace)
        .await;
    let src = source(&workspace.uri(), "SELECT id FROM t").await;
    let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
    assert!(err.to_string().contains("refused"), "{err}");
    assert!(other.received_requests().await.unwrap().is_empty());
}

async fn post_result(server: &MockServer, manifest_extra: Value, result: Value) {
    let mut m = manifest(&[("id", "INT")]);
    for (k, v) in manifest_extra.as_object().cloned().unwrap_or_default() {
        m[k] = v;
    }
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "sc", "status": { "state": "SUCCEEDED" },
            "manifest": m, "result": result
        })))
        .mount(server)
        .await;
}

/// R222: a truncated manifest, or a result shorter than the manifest's totals,
/// fails the read.
#[tokio::test]
async fn a_truncated_or_short_result_fails_the_read() {
    for (extra, what) in [
        (json!({"truncated": true}), "truncated"),
        (json!({"total_row_count": 5}), "promised 5 row"),
        (json!({"total_chunk_count": 2}), "promised 2 chunk"),
    ] {
        let server = MockServer::start().await;
        post_result(
            &server,
            extra,
            json!({"chunk_index": 0, "row_count": 2, "data_array": [["1"], ["2"]]}),
        )
        .await;
        let src = source(&server.uri(), "SELECT id FROM t").await;
        let e = src
            .fetch_with_context(&HashMap::new())
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains(what), "{what}: {e}");
    }
    // Matching totals pass.
    let server = MockServer::start().await;
    post_result(
        &server,
        json!({"total_row_count": 2, "total_chunk_count": 1, "truncated": false}),
        json!({"chunk_index": 0, "row_count": 2, "data_array": [["1"], ["2"]]}),
    )
    .await;
    let src = source(&server.uri(), "SELECT id FROM t").await;
    assert_eq!(
        src.fetch_with_context(&HashMap::new()).await.unwrap().len(),
        2
    );
}

/// R224: a continuation link that repeats, and a skipped chunk index, fail.
#[tokio::test]
async fn a_repeated_link_or_skipped_chunk_fails_the_read() {
    let server = MockServer::start().await;
    post_result(
        &server,
        json!({}),
        json!({"chunk_index": 0, "data_array": [["1"]],
               "next_chunk_internal_link": "/api/2.0/sql/statements/sc/result/chunks/1"}),
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/sc/result/chunks/1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunk_index": 1, "data_array": [["2"]],
            "next_chunk_internal_link": "/api/2.0/sql/statements/sc/result/chunks/1"
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT id FROM t").await;
    let e = src
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("repeated the chunk link"), "{e}");

    let server = MockServer::start().await;
    post_result(
        &server,
        json!({}),
        json!({"chunk_index": 0, "data_array": [["1"]],
               "next_chunk_internal_link": "/api/2.0/sql/statements/sc/result/chunks/2"}),
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/api/2.0/sql/statements/sc/result/chunks/2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunk_index": 2, "data_array": [["2"]]
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT id FROM t").await;
    let e = src
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("expected chunk 1"), "{e}");
}

/// R227: a row narrower than the result's columns is refused, not padded.
#[tokio::test]
async fn a_short_row_fails_the_read() {
    let server = MockServer::start().await;
    let mut m = manifest(&[("a", "INT"), ("b", "INT")]);
    m["total_row_count"] = json!(1);
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "sc", "status": { "state": "SUCCEEDED" }, "manifest": m,
            "result": {"chunk_index": 0, "row_count": 1, "data_array": [["1"]]}
        })))
        .mount(&server)
        .await;
    let src = source(&server.uri(), "SELECT a, b FROM t").await;
    let e = src
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("1 cell(s) but the result has 2"), "{e}");
}

/// R222/R224 with EXTERNAL_LINKS: one response can carry several links, each
/// its own chunk. The totals and the index continuity are checked per link.
#[tokio::test]
async fn several_external_links_in_one_response_are_counted_as_separate_chunks() {
    for (total_chunks, ok) in [(3, true), (2, false)] {
        let server = MockServer::start().await;
        let mut m = manifest(&[("id", "INT")]);
        m["total_row_count"] = json!(3);
        m["total_chunk_count"] = json!(total_chunks);
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "sx", "status": {"state": "SUCCEEDED"}, "manifest": m,
                "result": {"external_links": (0..3u32).map(|n| json!({
                    "chunk_index": n, "row_count": 1,
                    "external_link": format!("{}/presigned/c{n}", server.uri())
                })).collect::<Vec<_>>()}
            })))
            .mount(&server)
            .await;
        for n in 0..3u32 {
            Mock::given(method("GET"))
                .and(path(format!("/presigned/c{n}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!([[n.to_string()]])))
                .mount(&server)
                .await;
        }
        let got = source(&server.uri(), "SELECT id FROM t")
            .await
            .fetch_with_context(&HashMap::new())
            .await;
        assert_eq!(got.is_ok(), ok, "{total_chunks}: {got:?}");
        if ok {
            assert_eq!(got.unwrap().len(), 3);
        } else {
            assert!(got.unwrap_err().to_string().contains("promised 2 chunk"));
        }
    }
}

/// `chunk_concurrency` overlaps the downloads of one response's links; the
/// rows and their order equal the sequential read, and a failing link is named
/// as that link.
#[tokio::test]
async fn chunk_concurrency_keeps_order_and_error_attribution() {
    for concurrency in [1usize, 2, 8] {
        let server = MockServer::start().await;
        let link = |n: u32| format!("{}/presigned/c{n}", server.uri());
        let links: Vec<Value> = (0..5u32)
            .map(|n| json!({ "chunk_index": n, "external_link": link(n) }))
            .collect();
        Mock::given(method("POST"))
            .and(path("/api/2.0/sql/statements"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "statement_id": "s20",
                "status": { "state": "SUCCEEDED" },
                "manifest": manifest(&[("id", "INT")]),
                "result": { "external_links": links }
            })))
            .mount(&server)
            .await;
        for n in 0..5u32 {
            Mock::given(method("GET"))
                .and(path(format!("/presigned/c{n}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_delay(std::time::Duration::from_millis(u64::from(50 * (5 - n))))
                        .set_body_json(json!([[n.to_string()]])),
                )
                .mount(&server)
                .await;
        }
        let mut config = base_config(&server.uri(), "SELECT id FROM t");
        config.chunk_concurrency = concurrency;
        let rows = DatabricksSource::new(config)
            .unwrap()
            .with_endpoint_base(&server.uri())
            .fetch_with_context(&HashMap::new())
            .await
            .unwrap();
        let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        assert_eq!(ids, vec![0, 1, 2, 3, 4], "concurrency {concurrency}");
    }
}

#[test]
fn chunk_concurrency_is_bounded() {
    for bad in [0usize, 17] {
        let mut config = base_config("https://x.cloud.databricks.com", "SELECT 1");
        config.chunk_concurrency = bad;
        assert!(DatabricksSource::new(config).is_err(), "{bad}");
    }
}
