//! Integration tests for the BigQuery source.
//!
//! Drives [`BigQuerySource`] against a wiremock server mocking the BigQuery
//! REST API. The same OAuth-token + service-account dance the sink tests
//! use lets us run the real `gcp_bigquery_client` client end-to-end without
//! reaching out to GCP — we just point both the auth and `v2` base URLs at
//! the local mock.

use std::collections::HashMap;

use faucet_core::Source;
use faucet_source_bigquery::{BigQueryCredentials, BigQuerySource, BigQuerySourceConfig};
use futures::StreamExt;
use gcp_bigquery_client::client_builder::ClientBuilder;
use serde::Serialize;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const PROJECT_ID: &str = "test-project";
const AUTH_TOKEN_PATH: &str = "/:o/oauth2/token";
const AUTH_SCOPE_BASE: &str = "/auth/bigquery";

#[derive(Serialize)]
struct FakeToken {
    access_token: &'static str,
    token_type: &'static str,
    expires_in: u32,
}

fn fake_token() -> FakeToken {
    FakeToken {
        access_token: "fake-token",
        token_type: "bearer",
        expires_in: 9_999_999,
    }
}

fn dummy_service_account_json(oauth_server: &str) -> Value {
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

async fn mount_token(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path(AUTH_TOKEN_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(fake_token()))
        .mount(server)
        .await;
}

async fn build_source(
    server: &MockServer,
    config: BigQuerySourceConfig,
) -> (BigQuerySource, tempfile::NamedTempFile) {
    let sa_json = dummy_service_account_json(&server.uri());
    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        sa_file.path(),
        serde_json::to_string_pretty(&sa_json).unwrap(),
    )
    .unwrap();

    // One token provider shared by the typed client and the result-page
    // reader, which sends `jobs.getQueryResults` to `{api_host}/bigquery/v2`.
    let tokens =
        faucet_common_bigquery::token_provider(&BigQueryCredentials::ServiceAccountKeyPath {
            path: sa_file.path().to_str().unwrap().into(),
        })
        .await
        .expect("token provider against mock");
    let client = ClientBuilder::new()
        .with_v2_base_url(server.uri())
        .build_from_authenticator(tokens.clone())
        .await
        .expect("build bigquery client against mock");
    let mut config = config;
    if config.api_host.is_none() {
        config.api_host = Some(server.uri());
    }

    (
        BigQuerySource::from_parts_with_tokens(config, client, tokens),
        sa_file,
    )
}

/// Path of a `jobs.getQueryResults` request for `job`.
fn results_path(job: &str) -> String {
    format!("/bigquery/v2/projects/{PROJECT_ID}/queries/{job}")
}

fn schema_two_cols() -> Value {
    json!({
        "fields": [
            {"name": "id", "type": "INTEGER"},
            {"name": "name", "type": "STRING"}
        ]
    })
}

fn rows(start: i64, count: i64) -> Vec<Value> {
    (start..start + count)
        .map(|i| json!({"f": [{"v": i.to_string()}, {"v": format!("name-{i}")}]}))
        .collect()
}

fn default_config() -> BigQuerySourceConfig {
    BigQuerySourceConfig::new(
        PROJECT_ID,
        BigQueryCredentials::ApplicationDefault,
        "SELECT id, name FROM events",
    )
    .with_batch_size(10)
}

#[tokio::test]
async fn fetch_all_returns_rows_when_first_response_is_complete() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-1"},
            "totalBytesProcessed": "2048",
            "rows": rows(0, 3),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let meter = std::sync::Arc::new(faucet_core::UsageMeter::new());
    src.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "bigquery",
        )
        .with_meter(meter.clone()),
    ));
    let rows = src.fetch_all().await.unwrap();
    let usage = meter.snapshot();
    assert_eq!(usage.source_roundtrips.get("query"), Some(&1));
    assert_eq!(usage.signals.len(), 1);
    assert_eq!(usage.signals[0].kind, "bytes_processed");
    assert_eq!(usage.signals[0].quantity, 2048.0);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], json!({"id": 0, "name": "name-0"}));
    assert_eq!(rows[2], json!({"id": 2, "name": "name-2"}));
}

#[tokio::test]
async fn fetch_all_paginates_via_page_token() {
    let server = MockServer::start().await;
    mount_token(&server).await;

    // jobs.query: first page (rows 0..5) + pageToken.
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-page"},
            "rows": rows(0, 5),
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;

    // getQueryResults: second page (rows 5..10) — final page (no further token).
    Mock::given(method("GET"))
        .and(path(results_path("job-page")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(5, 5),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0]["id"], 0);
    assert_eq!(rows[9]["id"], 9);
}

#[tokio::test]
async fn stream_pages_chunks_by_batch_size() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-stream"},
            "rows": rows(0, 13),
        })))
        .mount(&server)
        .await;

    // batch_size = 5 → 13 rows yield 3 pages of [5, 5, 3].
    let (src, _f) = build_source(&server, default_config().with_batch_size(5)).await;
    let ctx = HashMap::new();
    let mut sizes = Vec::new();
    let mut pages = src.stream_pages(&ctx, 0);
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        assert!(page.bookmark.is_none());
        sizes.push(page.records.len());
    }
    assert_eq!(sizes, vec![5, 5, 3]);
}

#[tokio::test]
async fn stream_pages_batch_size_zero_emits_one_page() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-flat"},
            "rows": rows(0, 7),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config().with_batch_size(0)).await;
    let ctx = HashMap::new();
    let pages: Vec<_> = src.stream_pages(&ctx, 0).collect().await;
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].as_ref().unwrap().records.len(), 7);
}

#[tokio::test]
async fn polls_until_job_complete_when_first_response_is_incomplete() {
    let server = MockServer::start().await;
    mount_token(&server).await;

    // jobs.query returns jobComplete=false (statement still running).
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": false,
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-poll"},
        })))
        .mount(&server)
        .await;

    // First poll: still not complete.
    Mock::given(method("GET"))
        .and(path(results_path("job-poll")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": false,
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    // Subsequent poll: complete with rows.
    Mock::given(method("GET"))
        .and(path(results_path("job-poll")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(0, 2),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], 0);
}

#[tokio::test]
async fn submits_positional_bindings_for_params_and_context() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-binds"},
            "rows": rows(0, 1),
        })))
        .mount(&server)
        .await;

    let cfg = default_config()
        .with_params(vec![json!("us-east")])
        .with_location("EU");
    let mut cfg = cfg;
    cfg.query = "SELECT * FROM events WHERE region = ? AND id > {parent.min_id}".into();
    let (src, _f) = build_source(&server, cfg).await;

    let mut ctx = HashMap::new();
    ctx.insert("parent.min_id".to_string(), json!(100));
    src.fetch_with_context(&ctx).await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    let query_req = reqs
        .iter()
        .find(|r| r.url.path().ends_with("/queries"))
        .expect("captured jobs.query request");
    let body: Value = serde_json::from_slice(&query_req.body).unwrap();
    assert_eq!(
        body["query"],
        "SELECT * FROM events WHERE region = ? AND id > ?"
    );
    assert_eq!(body["parameterMode"], "POSITIONAL");
    let params = body["queryParameters"].as_array().unwrap();
    assert_eq!(params.len(), 2);
    assert_eq!(params[0]["parameterValue"]["value"], "us-east");
    assert_eq!(params[1]["parameterValue"]["value"], "100");
    assert_eq!(body["location"], "EU");
}

#[tokio::test]
async fn a_context_token_before_a_static_marker_binds_in_textual_order() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-order"},
            "rows": rows(0, 1),
        })))
        .mount(&server)
        .await;

    let mut cfg = default_config().with_params(vec![json!("us-east")]);
    cfg.query = "SELECT * FROM events WHERE id > {parent.min_id} AND region = ?".into();
    let (src, _f) = build_source(&server, cfg).await;
    let mut ctx = HashMap::new();
    ctx.insert("parent.min_id".to_string(), json!(100));
    src.fetch_with_context(&ctx).await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    let query_req = reqs
        .iter()
        .find(|r| r.url.path().ends_with("/queries"))
        .expect("captured jobs.query request");
    let body: Value = serde_json::from_slice(&query_req.body).unwrap();
    let params = body["queryParameters"].as_array().unwrap();
    assert_eq!(params[0]["parameterValue"]["value"], "100");
    assert_eq!(params[1]["parameterValue"]["value"], "us-east");
}

#[tokio::test]
async fn fetch_all_decodes_all_bigquery_types_to_json() {
    // Type-aware decoding end-to-end through `jobs.query`: INTEGER, FLOAT,
    // BOOL, STRING, TIMESTAMP, a nested RECORD, and a REPEATED column all
    // round-trip into the expected JSON shapes.
    let server = MockServer::start().await;
    mount_token(&server).await;

    let schema = json!({
        "fields": [
            {"name": "id", "type": "INTEGER"},
            {"name": "ratio", "type": "FLOAT"},
            {"name": "active", "type": "BOOLEAN"},
            {"name": "label", "type": "STRING"},
            {"name": "ts", "type": "TIMESTAMP"},
            {"name": "tags", "type": "STRING", "mode": "REPEATED"},
            {
                "name": "owner",
                "type": "RECORD",
                "fields": [
                    {"name": "uid", "type": "INTEGER"},
                    {"name": "email", "type": "STRING"}
                ]
            }
        ]
    });
    // A single row exercising every cell shape BigQuery returns.
    let row = json!({"f": [
        {"v": "42"},
        {"v": "2.5"},
        {"v": "true"},
        {"v": "hello"},
        {"v": "1.7e9"},
        {"v": [{"v": "a"}, {"v": "b"}]},
        {"v": {"f": [{"v": "7"}, {"v": "x@y.z"}]}}
    ]});

    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema,
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-types"},
            "rows": [row],
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0],
        json!({
            "id": 42,
            "ratio": 2.5,
            "active": true,
            "label": "hello",
            "ts": "2023-11-14T22:13:20Z",
            "tags": ["a", "b"],
            "owner": {"uid": 7, "email": "x@y.z"}
        })
    );
}

#[tokio::test]
async fn fetch_all_paginates_across_three_pages_via_get_query_results() {
    // jobs.query → page 1 (+tok-1); getQueryResults → page 2 (+tok-2);
    // getQueryResults → page 3 (no token, final). All three pages flow
    // through the getQueryResults polling/paging loop.
    let server = MockServer::start().await;
    mount_token(&server).await;

    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-3pages"},
            "rows": rows(0, 4),
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;

    // Second page carries a further pageToken so the loop iterates again.
    Mock::given(method("GET"))
        .and(path(results_path("job-3pages")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(4, 4),
            "pageToken": "tok-2",
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    // Final page: no pageToken.
    Mock::given(method("GET"))
        .and(path(results_path("job-3pages")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(8, 2),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0]["id"], 0);
    assert_eq!(rows[4]["id"], 4);
    assert_eq!(rows[9]["id"], 9);
    assert_eq!(rows[9]["name"], "name-9");
}

#[tokio::test]
async fn stream_pages_initial_response_without_rows_then_paginates() {
    // jobs.query returns a complete-but-rowless first response carrying only a
    // pageToken (exercises `rows_from_response_owned`'s None branch); the
    // actual rows arrive via getQueryResults.
    let server = MockServer::start().await;
    mount_token(&server).await;

    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-norows"},
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path(results_path("job-norows")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(0, 3),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config().with_batch_size(0)).await;
    let ctx = HashMap::new();
    let pages: Vec<_> = src.stream_pages(&ctx, 0).collect().await;
    assert_eq!(pages.len(), 1);
    let page = pages[0].as_ref().unwrap();
    assert_eq!(page.records.len(), 3);
    assert_eq!(page.records[0], json!({"id": 0, "name": "name-0"}));
}

#[tokio::test]
async fn fetch_all_errors_when_job_query_returns_non_2xx() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "error": {"code": 403, "message": "Access Denied"}
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    match src.fetch_all().await {
        Err(faucet_core::FaucetError::Source(m)) => {
            assert!(m.contains("jobs.query failed"), "got: {m}");
        }
        other => panic!("expected Source error, got: {other:?}"),
    }
}

#[tokio::test]
async fn fetch_all_errors_when_get_query_results_returns_non_2xx() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    // First page completes with a token, forcing a getQueryResults call.
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-getfail"},
            "rows": rows(0, 1),
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path("job-getfail")))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    match src.fetch_all().await {
        Err(faucet_core::FaucetError::Source(m)) => {
            assert!(m.contains("getQueryResults failed"), "got: {m}");
        }
        other => panic!("expected Source error, got: {other:?}"),
    }
}

#[tokio::test]
async fn fetch_all_errors_when_job_reference_missing() {
    // A complete 200 response with rows but no jobReference must surface a
    // typed Source error rather than silently proceeding.
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(0, 1),
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    match src.fetch_all().await {
        Err(faucet_core::FaucetError::Source(m)) => {
            assert!(m.contains("missing jobReference"), "got: {m}");
        }
        other => panic!("expected Source error, got: {other:?}"),
    }
}

#[tokio::test]
async fn submits_typed_bool_and_float_param_types() {
    // `bq_param_type` infers BOOL / FLOAT64 / INT64 from the JSON value so a
    // numeric/boolean bind isn't forced to STRING. A JSON null becomes a typed
    // NULL with the value omitted.
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-typed"},
            "rows": rows(0, 1),
        })))
        .mount(&server)
        .await;

    let cfg = default_config().with_params(vec![
        json!(true),
        json!(2.5),
        json!(7),
        json!(null),
        json!(u64::MAX),
    ]);
    let (src, _f) = build_source(&server, cfg).await;
    src.fetch_all().await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    let query_req = reqs
        .iter()
        .find(|r| r.url.path().ends_with("/queries"))
        .expect("captured jobs.query request");
    let body: Value = serde_json::from_slice(&query_req.body).unwrap();
    let params = body["queryParameters"].as_array().unwrap();
    assert_eq!(params.len(), 5);
    assert_eq!(params[4]["parameterType"]["type"], "NUMERIC");
    assert_eq!(params[4]["parameterValue"]["value"], "18446744073709551615");
    assert_eq!(params[0]["parameterType"]["type"], "BOOL");
    assert_eq!(params[0]["parameterValue"]["value"], "true");
    assert_eq!(params[1]["parameterType"]["type"], "FLOAT64");
    assert_eq!(params[1]["parameterValue"]["value"], "2.5");
    assert_eq!(params[2]["parameterType"]["type"], "INT64");
    assert_eq!(params[2]["parameterValue"]["value"], "7");
    // JSON null → typed STRING NULL: value omitted from the value object.
    assert_eq!(params[3]["parameterType"]["type"], "STRING");
    assert!(
        params[3]["parameterValue"]["value"].is_null(),
        "null bind must omit the value: {:?}",
        params[3]
    );
}

#[tokio::test]
async fn connector_name_schema_and_dataset_uri_are_exposed() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    let mut cfg = default_config();
    cfg.query = "SELECT 1".into();
    let (src, _f) = build_source(&server, cfg).await;

    assert_eq!(src.connector_name(), "bigquery");
    assert_eq!(src.dataset_uri(), "bigquery://test-project?query=SELECT 1");
    let schema = src.config_schema();
    // schema_for! emits an object schema describing the config struct.
    assert!(
        schema.get("properties").is_some() || schema.get("$ref").is_some(),
        "config_schema should be a JSON Schema object: {schema}"
    );
}

#[tokio::test]
async fn check_probe_passes_on_successful_dry_run() {
    use faucet_core::check::{CheckContext, ProbeStatus};
    let server = MockServer::start().await;
    mount_token(&server).await;
    // The doctor probe submits the query with dryRun=true to the same
    // jobs.query endpoint; a 200 → a passing probe.
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "jobReference": {"projectId": PROJECT_ID, "jobId": "dry"},
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let report = src.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.probes.len(), 1);
    assert_eq!(report.probes[0].name, "query");
    assert!(
        matches!(report.probes[0].status, ProbeStatus::Pass),
        "expected Pass, got: {:?}",
        report.probes[0].status
    );

    // And the submitted body really did carry dryRun=true.
    let reqs = server.received_requests().await.unwrap();
    let query_req = reqs
        .iter()
        .find(|r| r.url.path().ends_with("/queries"))
        .expect("captured dry-run request");
    let body: Value = serde_json::from_slice(&query_req.body).unwrap();
    assert_eq!(body["dryRun"], true);
}

/// Mount the dataset/table catalog mocks used by the discover tests:
/// two datasets (`sales`, `ops`); `sales` holds a table + a view (the view
/// must be skipped), `ops` holds one table. `tables.get` returns a schema for
/// both tables and a `numRows` for `orders` only.
async fn mount_discover_catalog(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kind": "bigquery#datasetList",
            "etag": "e",
            "datasets": [
                {"datasetReference": {"projectId": PROJECT_ID, "datasetId": "sales"}},
                {"datasetReference": {"projectId": PROJECT_ID, "datasetId": "ops"}}
            ]
        })))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets/sales/tables")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables": [
                {
                    "tableReference": {"projectId": PROJECT_ID, "datasetId": "sales", "tableId": "orders"},
                    "type": "TABLE"
                },
                {
                    "tableReference": {"projectId": PROJECT_ID, "datasetId": "sales", "tableId": "orders_view"},
                    "type": "VIEW"
                }
            ]
        })))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets/ops/tables")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables": [
                {
                    "tableReference": {"projectId": PROJECT_ID, "datasetId": "ops", "tableId": "events"},
                    "type": "TABLE"
                }
            ]
        })))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!(
            "/projects/{PROJECT_ID}/datasets/sales/tables/orders"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tableReference": {"projectId": PROJECT_ID, "datasetId": "sales", "tableId": "orders"},
            "schema": {
                "fields": [
                    {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
                    {"name": "note", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "tags", "type": "STRING", "mode": "REPEATED"}
                ]
            },
            "numRows": "120"
        })))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path(format!(
            "/projects/{PROJECT_ID}/datasets/ops/tables/events"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tableReference": {"projectId": PROJECT_ID, "datasetId": "ops", "tableId": "events"},
            "schema": {
                "fields": [
                    {"name": "payload", "type": "JSON"}
                ]
            }
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn discover_enumerates_tables_with_schemas_and_estimates() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_discover_catalog(&server).await;

    let (src, _f) = build_source(&server, default_config()).await;
    assert!(src.supports_discover());
    let datasets = src.discover().await.unwrap();

    assert_eq!(datasets.len(), 2, "the view must be skipped: {datasets:?}");

    assert_eq!(datasets[0].name, "sales.orders");
    assert_eq!(datasets[0].kind, "table");
    assert_eq!(datasets[0].estimated_rows, Some(120));
    assert_eq!(
        datasets[0].config_patch,
        json!({"query": "SELECT * FROM `test-project.sales.orders`"})
    );
    let schema = datasets[0].schema.as_ref().unwrap();
    assert_eq!(schema["properties"]["id"]["type"], "integer");
    assert_eq!(
        schema["properties"]["note"]["type"],
        json!(["string", "null"])
    );
    assert_eq!(schema["properties"]["tags"]["type"], "array");

    assert_eq!(datasets[1].name, "ops.events");
    assert_eq!(datasets[1].estimated_rows, None, "no numRows = no estimate");
    let schema = datasets[1].schema.as_ref().unwrap();
    assert_eq!(
        schema["properties"]["payload"]["type"],
        json!(["object", "null"])
    );
}

#[tokio::test]
async fn discover_caps_table_count_and_schema_fetches() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_discover_catalog(&server).await;

    // max_tables = 1 → only `sales.orders` is enumerated (truncation branch);
    // max_schema_fetches = 0 → it is emitted name-only (no tables.get at all).
    let (src, _f) = build_source(&server, default_config()).await;
    let datasets = src.discover_with_caps(1, 0).await.unwrap();
    assert_eq!(datasets.len(), 1);
    assert_eq!(datasets[0].name, "sales.orders");
    assert!(datasets[0].schema.is_none(), "past the schema-fetch cap");
    assert_eq!(datasets[0].estimated_rows, None);
    assert_eq!(
        datasets[0].config_patch["query"],
        "SELECT * FROM `test-project.sales.orders`"
    );

    // No tables.get request may have been issued (schema fetches capped at 0).
    let reqs = server.received_requests().await.unwrap();
    assert!(
        !reqs.iter().any(|r| r.url.path().contains("/tables/orders")),
        "schema fetch must be skipped when past the cap"
    );
}

#[tokio::test]
async fn discover_paginates_dataset_and_table_lists() {
    let server = MockServer::start().await;
    mount_token(&server).await;

    // Dataset page 2 (matched only when pageToken=ds-2 is present).
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets")))
        .and(wiremock::matchers::query_param("pageToken", "ds-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kind": "bigquery#datasetList",
            "etag": "e",
            "datasets": [
                {"datasetReference": {"projectId": PROJECT_ID, "datasetId": "b"}}
            ]
        })))
        .mount(&server)
        .await;
    // Dataset page 1 (no pageToken) — carries the next-page token.
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kind": "bigquery#datasetList",
            "etag": "e",
            "datasets": [
                {"datasetReference": {"projectId": PROJECT_ID, "datasetId": "a"}}
            ],
            "nextPageToken": "ds-2"
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;

    // Dataset `a`: two table-list pages.
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets/a/tables")))
        .and(wiremock::matchers::query_param("pageToken", "t-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables": [
                {"tableReference": {"projectId": PROJECT_ID, "datasetId": "a", "tableId": "t2"}, "type": "TABLE"}
            ]
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets/a/tables")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "tables": [
                {"tableReference": {"projectId": PROJECT_ID, "datasetId": "a", "tableId": "t1"}, "type": "TABLE"}
            ],
            "nextPageToken": "t-2"
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;

    // Dataset `b`: an empty dataset (no `tables` key at all).
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets/b/tables")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    // Schema fetches capped at 0 so the catalog paging is what's under test.
    let datasets = src.discover_with_caps(500, 0).await.unwrap();
    let names: Vec<&str> = datasets.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(names, vec!["a.t1", "a.t2"]);
}

#[tokio::test]
async fn discover_surfaces_typed_error_on_catalog_failure() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets")))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "error": {"code": 403, "message": "Access Denied"}
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    match src.discover().await {
        Err(faucet_core::FaucetError::Source(m)) => {
            assert!(m.contains("catalog discovery failed"), "got: {m}");
        }
        other => panic!("expected Source error, got: {other:?}"),
    }
}

#[tokio::test]
async fn check_probe_fails_on_dry_run_error() {
    use faucet_core::check::{CheckContext, ProbeStatus};
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": {"code": 400, "message": "Syntax error"}
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let report = src.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.probes.len(), 1);
    match &report.probes[0].status {
        ProbeStatus::Fail { reason } => {
            assert!(reason.contains("dry-run failed"), "got: {reason}");
        }
        other => panic!("expected Fail, got: {other:?}"),
    }
    assert!(
        report.probes[0].hint.is_some(),
        "a failing probe should carry a remediation hint"
    );
}

/// #380: the source advertises the Arrow columnar fast path exactly when
/// `read_api` is enabled — the "columnar path is taken" acceptance criterion.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn columnar_taken_only_in_read_api_mode() {
    use faucet_core::Source as _;
    let server = MockServer::start().await;

    // Query mode → row path only.
    let (query_src, _sa1) = build_source(
        &server,
        BigQuerySourceConfig::new(
            PROJECT_ID,
            BigQueryCredentials::ApplicationDefault,
            "SELECT 1",
        ),
    )
    .await;
    assert!(!query_src.supports_columnar());

    // read_api mode → columnar fast path advertised.
    let (read_src, _sa2) = build_source(
        &server,
        BigQuerySourceConfig::new(PROJECT_ID, BigQueryCredentials::ApplicationDefault, "")
            .with_read_api("my_dataset.my_table"),
    )
    .await;
    assert!(read_src.supports_columnar());

    // Both entry points route to the Storage Read path when `read_api` is set.
    // Building the streams performs no gRPC (they are lazy), so we can exercise
    // the dispatch without a live BigQuery: just confirm a stream is returned.
    let ctx = HashMap::new();
    let _batches = read_src.stream_batches(&ctx, 0);
    let _pages = read_src.stream_pages(&ctx, 0);
}

/// The Storage Read session is opened through the run's call context: a
/// deadline that has already passed ends it before any connection is made.
#[cfg(feature = "arrow")]
#[tokio::test]
async fn storage_read_connect_honours_the_call_deadline() {
    use faucet_core::Source as _;
    let server = MockServer::start().await;
    let (src, _sa) = build_source(
        &server,
        BigQuerySourceConfig::new(
            PROJECT_ID,
            BigQueryCredentials::ServiceAccountKey {
                json: dummy_service_account_json(&server.uri()).to_string(),
            },
            "",
        )
        .with_read_api("my_dataset.my_table"),
    )
    .await;
    src.set_call_context(
        faucet_core::CallContext::new().with_deadline(tokio::time::Instant::now()),
    );
    let ctx = HashMap::new();
    let first = src
        .stream_batches(&ctx, 0)
        .next()
        .await
        .expect("the stream yields its failure");
    assert!(
        matches!(first, Err(faucet_core::FaucetError::Timeout { .. })),
        "the connect is cut off: {:?}",
        first.err()
    );
}

/// A result whose schema names a type the REST client cannot decode (`RANGE`)
/// is still read: the raw fallback re-sends the query with the same
/// `requestId` (so BigQuery returns the same job instead of running it twice)
/// and decodes the column as a string (SQL-172).
#[tokio::test]
async fn a_range_column_is_read_as_a_string() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    let body = json!({
        "jobComplete": true,
        "schema": {"fields": [
            {"name": "id", "type": "INTEGER"},
            {"name": "span", "type": "RANGE", "rangeElementType": {"type": "DATE"}}
        ]},
        "jobReference": {"projectId": PROJECT_ID, "jobId": "job-r"},
        "rows": [{"f": [{"v": "1"}, {"v": "[2024-01-01, 2024-02-01)"}]}],
    });
    for p in [
        format!("/projects/{PROJECT_ID}/queries"),
        format!("/bigquery/v2/projects/{PROJECT_ID}/queries"),
    ] {
        Mock::given(method("POST"))
            .and(path(p))
            .respond_with(ResponseTemplate::new(200).set_body_json(body.clone()))
            .mount(&server)
            .await;
    }
    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        sa_file.path(),
        dummy_service_account_json(&server.uri()).to_string(),
    )
    .unwrap();
    let client = ClientBuilder::new()
        .with_auth_base_url(format!("{}{AUTH_SCOPE_BASE}", server.uri()))
        .with_v2_base_url(server.uri())
        .build_from_service_account_key_file(sa_file.path().to_str().unwrap())
        .await
        .expect("client");
    let mut config = BigQuerySourceConfig::new(
        PROJECT_ID,
        BigQueryCredentials::ServiceAccountKeyPath {
            path: sa_file.path().to_str().unwrap().into(),
        },
        "SELECT id, span FROM t",
    );
    config.api_host = Some(server.uri());
    let src = BigQuerySource::from_parts(config, client);

    let rows = src
        .fetch_all()
        .await
        .expect("a RANGE column must not fail the read");
    assert_eq!(
        rows,
        vec![json!({"id": 1, "span": "[2024-01-01, 2024-02-01)"})]
    );

    let ids: Vec<Value> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path().ends_with("/queries"))
        .map(|r| serde_json::from_slice::<Value>(&r.body).unwrap()["requestId"].clone())
        .collect();
    assert_eq!(ids.len(), 2, "typed attempt + raw fallback");
    assert!(ids[0].is_string());
    assert_eq!(ids[0], ids[1], "the fallback reuses the requestId");
}

#[tokio::test]
async fn jobs_query_requests_integer_microsecond_timestamps() {
    // #862 M-052: the open-ended SCD2 sentinel survives exactly.
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": {"fields": [{"name": "valid_to", "type": "TIMESTAMP"}]},
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-ts"},
            "rows": [{"f": [{"v": "253402300799999999"}]}],
        })))
        .mount(&server)
        .await;
    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(
        rows,
        vec![json!({"valid_to": "9999-12-31T23:59:59.999999Z"})]
    );
    let reqs = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(
        &reqs
            .iter()
            .find(|r| r.url.path().ends_with("/queries"))
            .expect("jobs.query")
            .body,
    )
    .unwrap();
    assert_eq!(body["formatOptions"]["useInt64Timestamp"], json!(true));
}

const SENTINEL_MICROS: &str = "253402300799999999";
const SENTINEL: &str = "9999-12-31T23:59:59.999999Z";

async fn mount_sentinel_pages(server: &MockServer, job: &str, complete_first: bool) {
    let schema = json!({"fields": [{"name": "valid_to", "type": "TIMESTAMP"}]});
    let first = if complete_first {
        json!({
            "jobComplete": true,
            "schema": schema,
            "jobReference": {"projectId": PROJECT_ID, "jobId": job},
            "rows": [{"f": [{"v": SENTINEL_MICROS}]}],
            "pageToken": "p2",
        })
    } else {
        json!({
            "jobComplete": false,
            "jobReference": {"projectId": PROJECT_ID, "jobId": job},
        })
    };
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(first))
        .mount(server)
        .await;
    if !complete_first {
        Mock::given(method("GET"))
            .and(path(results_path(job)))
            .and(wiremock::matchers::query_param_is_missing("pageToken"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "jobComplete": true,
                "schema": schema,
                "rows": [{"f": [{"v": SENTINEL_MICROS}]}],
                "pageToken": "p2",
            })))
            .mount(server)
            .await;
    }
    for (token, next) in [("p2", Some("p3")), ("p3", None)] {
        let mut body = json!({
            "jobComplete": true,
            "schema": schema,
            "rows": [{"f": [{"v": SENTINEL_MICROS}]}],
        });
        if let Some(n) = next {
            body["pageToken"] = json!(n);
        }
        Mock::given(method("GET"))
            .and(path(results_path(job)))
            .and(wiremock::matchers::query_param("pageToken", token))
            .and(wiremock::matchers::query_param(
                "formatOptions.useInt64Timestamp",
                "true",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
    }
}

async fn assert_results_pages_use_int64_and_one_token(server: &MockServer, results_calls: usize) {
    let reqs = server.received_requests().await.unwrap();
    let results: Vec<_> = reqs
        .iter()
        .filter(|r| r.method.as_str() == "GET" && r.url.path().contains("/queries/"))
        .collect();
    assert_eq!(results.len(), results_calls);
    for r in &results {
        let pairs: Vec<(String, String)> = r.url.query_pairs().into_owned().collect();
        assert!(
            pairs.contains(&("formatOptions.useInt64Timestamp".into(), "true".into())),
            "every getQueryResults page asks for integer microseconds: {}",
            r.url
        );
        assert_eq!(
            r.headers.get("authorization").unwrap().to_str().unwrap(),
            "Bearer fake-token"
        );
    }
    let tokens = reqs
        .iter()
        .filter(|r| r.url.path() == AUTH_TOKEN_PATH)
        .count();
    assert_eq!(tokens, 1, "one cached token serves every page");
}

#[tokio::test]
async fn every_result_page_keeps_microsecond_timestamps_exact() {
    // #862 M-052: getQueryResults pages, not only jobs.query, are exact.
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_sentinel_pages(&server, "job-sentinel", true).await;
    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows, vec![json!({"valid_to": SENTINEL}); 3]);
    assert_results_pages_use_int64_and_one_token(&server, 2).await;
}

#[tokio::test]
async fn streamed_result_pages_after_a_poll_keep_microsecond_timestamps_exact() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_sentinel_pages(&server, "job-sentinel-poll", false).await;
    let (src, _f) = build_source(&server, default_config().with_batch_size(0)).await;
    let ctx = HashMap::new();
    let mut stream = src.stream_pages(&ctx, 0);
    let mut rows = Vec::new();
    while let Some(page) = stream.next().await {
        rows.extend(page.unwrap().records);
    }
    assert_eq!(rows, vec![json!({"valid_to": SENTINEL}); 3]);
    assert_results_pages_use_int64_and_one_token(&server, 3).await;
}

#[tokio::test]
async fn from_parts_builds_its_result_reader_from_the_config_credentials() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_sentinel_pages(&server, "job-sentinel-parts", true).await;
    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        sa_file.path(),
        dummy_service_account_json(&server.uri()).to_string(),
    )
    .unwrap();
    let creds = BigQueryCredentials::ServiceAccountKeyPath {
        path: sa_file.path().to_str().unwrap().into(),
    };
    let tokens = faucet_common_bigquery::token_provider(&creds)
        .await
        .unwrap();
    let client = ClientBuilder::new()
        .with_v2_base_url(server.uri())
        .build_from_authenticator(tokens)
        .await
        .unwrap();
    let mut config = BigQuerySourceConfig::new(PROJECT_ID, creds, "SELECT valid_to FROM t");
    config.api_host = Some(server.uri());
    let src = BigQuerySource::from_parts(config, client);
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows, vec![json!({"valid_to": SENTINEL}); 3]);
}

#[tokio::test]
async fn result_reader_credential_failure_is_a_typed_auth_error() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_sentinel_pages(&server, "job-sentinel-bad", true).await;
    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        sa_file.path(),
        dummy_service_account_json(&server.uri()).to_string(),
    )
    .unwrap();
    let client = ClientBuilder::new()
        .with_auth_base_url(format!("{}{AUTH_SCOPE_BASE}", server.uri()))
        .with_v2_base_url(server.uri())
        .build_from_service_account_key_file(sa_file.path().to_str().unwrap())
        .await
        .unwrap();
    let mut config = BigQuerySourceConfig::new(
        PROJECT_ID,
        BigQueryCredentials::ServiceAccountKey {
            json: "{not json".into(),
        },
        "SELECT valid_to FROM t",
    );
    config.api_host = Some(server.uri());
    let src = BigQuerySource::from_parts(config, client);
    let err = src.fetch_all().await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Auth(ref m) if m.contains("invalid service account JSON")),
        "{err:?}"
    );
}

/// A typed client plus the raw target pointed at `server`, for exercising the
/// shared `tolerant_*` fallbacks directly (#862 L-093).
async fn raw_parts(
    server: &MockServer,
) -> (
    gcp_bigquery_client::Client,
    BigQueryCredentials,
    tempfile::NamedTempFile,
) {
    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        sa_file.path(),
        dummy_service_account_json(&server.uri()).to_string(),
    )
    .unwrap();
    let creds = BigQueryCredentials::ServiceAccountKeyPath {
        path: sa_file.path().to_str().unwrap().into(),
    };
    let tokens = faucet_common_bigquery::token_provider(&creds)
        .await
        .expect("token provider");
    let client = ClientBuilder::new()
        .with_v2_base_url(server.uri())
        .build_from_authenticator(tokens)
        .await
        .expect("client");
    (client, creds, sa_file)
}

async fn mount_both(server: &MockServer, verb: &str, tail: &str, response: ResponseTemplate) {
    for p in [tail.to_string(), format!("/bigquery/v2{tail}")] {
        Mock::given(method(verb))
            .and(path(p))
            .respond_with(response.clone())
            .mount(server)
            .await;
    }
}

#[tokio::test]
async fn get_job_falls_back_on_an_unknown_column_type() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    let job = json!({
        "jobReference": {"projectId": PROJECT_ID, "jobId": "j1"},
        "status": {"state": "DONE"},
        "statistics": {"query": {"schema": {"fields": [
            {"name": "span", "type": "RANGE", "rangeElementType": {"type": "DATE"}}
        ]}}}
    });
    let tail = format!("/projects/{PROJECT_ID}/jobs/j1");
    mount_both(
        &server,
        "GET",
        &tail,
        ResponseTemplate::new(200).set_body_json(job),
    )
    .await;
    let (client, creds, _f) = raw_parts(&server).await;
    let target = faucet_common_bigquery::raw::RawTarget {
        creds: &creds,
        host: Some(&server.uri()),
    };
    let job =
        faucet_common_bigquery::raw::tolerant_get_job(&client, target, PROJECT_ID, "j1", None)
            .await
            .expect("the raw fallback decodes the job");
    let fields = job
        .statistics
        .and_then(|s| s.query)
        .and_then(|q| q.schema)
        .and_then(|s| s.fields)
        .expect("schema");
    assert!(matches!(
        fields[0].r#type,
        gcp_bigquery_client::model::field_type::FieldType::String
    ));
}

#[tokio::test]
async fn get_query_results_falls_back_and_keeps_an_error_status() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    let page = json!({
        "jobComplete": true,
        "jobReference": {"projectId": PROJECT_ID, "jobId": "j2"},
        "schema": {"fields": [{"name": "span", "type": "RANGE"}]},
        "rows": [{"f": [{"v": "[1, 2)"}]}],
        "totalRows": "1"
    });
    mount_both(
        &server,
        "GET",
        &format!("/projects/{PROJECT_ID}/queries/j2"),
        ResponseTemplate::new(200).set_body_json(page),
    )
    .await;
    mount_both(
        &server,
        "GET",
        &format!("/projects/{PROJECT_ID}/queries/j3"),
        ResponseTemplate::new(502).set_body_string("<html>Bad Gateway</html>"),
    )
    .await;
    let (client, creds, _f) = raw_parts(&server).await;
    let target = faucet_common_bigquery::raw::RawTarget {
        creds: &creds,
        host: Some(&server.uri()),
    };
    let params =
        gcp_bigquery_client::model::get_query_results_parameters::GetQueryResultsParameters::default();
    let ok = faucet_common_bigquery::raw::tolerant_get_query_results(
        &client,
        target,
        PROJECT_ID,
        "j2",
        params.clone(),
    )
    .await
    .expect("the raw fallback decodes the page");
    assert_eq!(ok.rows.map(|r| r.len()), Some(1));

    let err = faucet_common_bigquery::raw::tolerant_get_query_results(
        &client, target, PROJECT_ID, "j3", params,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("502"), "{err}");
}

/// A `jobs.query` whose first page hands over to `getQueryResults` for `job`.
async fn mount_first_page_with_token(server: &MockServer, job: &str) {
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": job},
            "rows": rows(0, 2),
            "pageToken": "tok-1",
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn a_transient_result_page_failure_is_retried() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_first_page_with_token(&server, "job-flaky").await;
    // One 503 backendError, then a 403 rateLimitExceeded, then the page.
    Mock::given(method("GET"))
        .and(path(results_path("job-flaky")))
        .respond_with(ResponseTemplate::new(503).set_body_json(json!({
            "error": {"code": 503, "message": "backend", "errors": [{"reason": "backendError"}]}
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path("job-flaky")))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "error": {"code": 403, "message": "slow down", "errors": [{"reason": "rateLimitExceeded"}]}
        })))
        .up_to_n_times(1)
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path("job-flaky")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(2, 3),
        })))
        .with_priority(3)
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[4]["id"], 4);
    let results = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == results_path("job-flaky"))
        .count();
    assert_eq!(results, 3, "two retries, then the page");
}

/// A transient reason under a non-retryable status (an `internalError`
/// reported as a 400) is retried as a 503.
#[tokio::test]
async fn a_transient_reason_under_a_client_status_is_retried() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_first_page_with_token(&server, "job-internal").await;
    Mock::given(method("GET"))
        .and(path(results_path("job-internal")))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "error": {"code": 400, "message": "internal", "errors": [{"reason": "internalError"}]}
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path("job-internal")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(2, 3),
        })))
        .with_priority(2)
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let rows = src.fetch_all().await.unwrap();
    assert_eq!(rows.len(), 5);
    let results = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == results_path("job-internal"))
        .count();
    assert_eq!(results, 2, "one retry, then the page");
}

#[tokio::test]
async fn a_permanent_result_page_failure_is_not_retried() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_first_page_with_token(&server, "job-denied").await;
    Mock::given(method("GET"))
        .and(path(results_path("job-denied")))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "error": {"code": 403, "message": "Access Denied", "errors": [{"reason": "accessDenied"}]}
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let err = src.fetch_all().await.unwrap_err();
    assert!(
        matches!(&err, faucet_core::FaucetError::Source(m) if m.contains("getQueryResults failed")),
        "{err:?}"
    );
    let results = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == results_path("job-denied"))
        .count();
    assert_eq!(results, 1);
}

#[tokio::test]
async fn jobs_query_carries_a_request_id_and_a_retry_policy_is_honoured() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    mount_first_page_with_token(&server, "job-policy").await;
    Mock::given(method("GET"))
        .and(path(results_path("job-policy")))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let src = src.with_retry_policy(faucet_core::RetryPolicy {
        max_attempts: 2,
        base: std::time::Duration::from_millis(1),
        ..Default::default()
    });
    assert!(src.fetch_all().await.is_err());
    let requests = server.received_requests().await.unwrap();
    let results = requests
        .iter()
        .filter(|r| r.url.path() == results_path("job-policy"))
        .count();
    assert_eq!(results, 2, "max_attempts from the injected policy");
    let query = requests
        .iter()
        .find(|r| r.url.path().ends_with("/queries"))
        .expect("jobs.query sent");
    let body: Value = serde_json::from_slice(&query.body).unwrap();
    assert!(
        body["requestId"].as_str().is_some_and(|s| !s.is_empty()),
        "{body}"
    );
}

/// A service that keeps returning the same result `pageToken` fails the read
/// instead of looping forever, on both the buffered and the streaming path
/// (R70).
#[tokio::test]
async fn a_repeated_page_token_fails_buffered_and_streaming() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-cycle"},
            "rows": rows(0, 2),
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path("job-cycle")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(2, 2),
            "pageToken": "tok-1",
        })))
        .mount(&server)
        .await;

    let (src, _f) = build_source(&server, default_config()).await;
    let err = src.fetch_all().await.unwrap_err().to_string();
    assert!(err.contains("repeated a result pageToken"), "{err}");

    let (src, _f) = build_source(&server, default_config()).await;
    let ctx = std::collections::HashMap::new();
    let mut pages = src.stream_pages(&ctx, 10);
    let mut failed = None;
    while let Some(page) = futures::StreamExt::next(&mut pages).await {
        if let Err(e) = page {
            failed = Some(e.to_string());
            break;
        }
    }
    assert!(
        failed.is_some_and(|e| e.contains("repeated a result pageToken")),
        "the streaming loop refuses the cycle too"
    );
}

/// A catalog listing whose next-page token repeats fails discovery (R70).
#[tokio::test]
async fn discovery_paging_cycle_fails() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("GET"))
        .and(path(format!("/projects/{PROJECT_ID}/datasets")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kind": "bigquery#datasetList",
            "etag": "e",
            "datasets": [
                {"datasetReference": {"projectId": PROJECT_ID, "datasetId": "a"}}
            ],
            "nextPageToken": "same"
        })))
        .mount(&server)
        .await;
    let (src, _f) = build_source(&server, default_config()).await;
    let err = src.discover().await.unwrap_err().to_string();
    assert!(
        err.contains("repeated a dataset listing pageToken"),
        "{err}"
    );
}

fn cancel_path(job: &str) -> String {
    format!("/projects/{PROJECT_ID}/jobs/{job}/cancel")
}

async fn mount_never_complete(server: &MockServer, job: &str) {
    mount_token(server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": false,
            "jobReference": {"projectId": PROJECT_ID, "jobId": job},
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(results_path(job)))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"jobComplete": false})))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path(cancel_path(job)))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kind": "bigquery#jobCancelResponse",
            "job": {"jobReference": {"projectId": PROJECT_ID, "jobId": job}}
        })))
        .mount(server)
        .await;
}

async fn cancels(server: &MockServer, job: &str) -> usize {
    let want = cancel_path(job);
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path() == want)
        .count()
}

#[tokio::test]
async fn a_poll_timeout_cancels_the_job_exactly_once() {
    let server = MockServer::start().await;
    mount_never_complete(&server, "job-slow").await;
    let mut cfg = default_config();
    cfg.poll_timeout = std::time::Duration::from_secs(1);
    let (src, _f) = build_source(&server, cfg).await;
    let err = src.fetch_all().await.unwrap_err().to_string();
    assert!(
        err.contains("poll_timeout") && err.contains("job cancelled"),
        "{err}"
    );
    assert_eq!(cancels(&server, "job-slow").await, 1);
}

#[tokio::test]
async fn a_finished_job_is_never_cancelled() {
    let server = MockServer::start().await;
    mount_token(&server).await;
    Mock::given(method("POST"))
        .and(path(format!("/projects/{PROJECT_ID}/queries")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jobComplete": true,
            "schema": schema_two_cols(),
            "rows": rows(0, 2),
            "jobReference": {"projectId": PROJECT_ID, "jobId": "job-done"},
        })))
        .mount(&server)
        .await;
    let (src, _f) = build_source(&server, default_config()).await;
    assert_eq!(src.fetch_all().await.unwrap().len(), 2);
    assert_eq!(cancels(&server, "job-done").await, 0);
}

#[tokio::test]
async fn dropping_a_stream_mid_poll_cancels_the_job() {
    let server = MockServer::start().await;
    mount_never_complete(&server, "job-drop").await;
    let mut cfg = default_config();
    cfg.poll_timeout = std::time::Duration::from_secs(0);
    let (src, _f) = build_source(&server, cfg).await;
    let ctx = HashMap::new();
    {
        let mut stream = src.stream_pages(&ctx, 10);
        // Let the first polls happen, then abandon the read.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(600), stream.next()).await;
    }
    for _ in 0..40 {
        if cancels(&server, "job-drop").await == 1 {
            return;
        }
        #[allow(clippy::disallowed_methods)]
        // a test polling a mock server for the drop-time cancel
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("dropping the stream did not cancel the job");
}
