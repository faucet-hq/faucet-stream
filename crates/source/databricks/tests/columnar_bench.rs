//! Differential tests for the opt-in scalar columnar read (#1191): the scalar
//! read must equal the row read value for value, key for key, page for page,
//! with the same non-finite count. The responses are canned Statement
//! Execution API results (every cell a string, the column types in the
//! manifest) served by a mock: Databricks has no local emulator, so these prove
//! that the two decoders agree, not the real service's typing.
#![cfg(feature = "columnar")]
// Run by hand: cargo test -p faucet-source-databricks --features columnar --test columnar_bench --release -- --ignored --nocapture

use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_core::{AuthSpec, Source};
use faucet_source_databricks::{
    DatabricksAuth, DatabricksReplication, DatabricksSource, DatabricksSourceConfig,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(uri: &str, batch_size: usize, columnar: bool) -> DatabricksSourceConfig {
    DatabricksSourceConfig {
        workspace_url: uri.into(),
        warehouse_id: "wh1".into(),
        sql: "SELECT * FROM t".into(),
        auth: AuthSpec::Inline(DatabricksAuth::Pat {
            token: "tok".into(),
        }),
        catalog: None,
        schema: None,
        parameters: Vec::new(),
        wait_timeout_secs: 50,
        poll_interval_secs: 1,
        statement_timeout_secs: 3600,
        batch_size,
        arrow_native: false,
        columnar,
        result_disposition: Default::default(),
        replication: DatabricksReplication::Full,
        state_key: None,
    }
}

fn source_of(config: DatabricksSourceConfig) -> DatabricksSource {
    let uri = config.workspace_url.clone();
    DatabricksSource::new(config)
        .expect("source")
        .with_endpoint_base(uri)
}

fn source(uri: &str, batch_size: usize, columnar: bool) -> DatabricksSource {
    source_of(config(uri, batch_size, columnar))
}

fn manifest(cols: &[(&str, &str)]) -> Value {
    let columns: Vec<Value> = cols
        .iter()
        .enumerate()
        .map(|(i, (n, t))| json!({ "name": n, "position": i, "type_name": t }))
        .collect();
    json!({ "format": "JSON_ARRAY", "schema": { "column_count": columns.len(), "columns": columns } })
}

/// A statement that finished with `rows` in one inline chunk.
async fn serve(cols: &[(&str, &str)], rows: Value) -> MockServer {
    let server = MockServer::start().await;
    let count = rows.as_array().map_or(0, Vec::len);
    Mock::given(method("POST"))
        .and(path("/api/2.0/sql/statements"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "statement_id": "s1",
            "status": { "state": "SUCCEEDED" },
            "manifest": manifest(cols),
            "result": { "chunk_index": 0, "row_offset": 0, "row_count": count, "data_array": rows }
        })))
        .mount(&server)
        .await;
    server
}

async fn scalar_pages(src: &DatabricksSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

/// Decoder-level benchmark over a canned response (design D25: the scalar read
/// must reach 1.2x the row read, else the source is dropped from the change and
/// listed on #1191). Ignored: CI never runs it; the ratio is printed, and the
/// test fails below 1.2x so a manual run states the verdict.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run by hand with --release"]
async fn scalar_read_is_at_least_1_2x_the_row_read() {
    use futures::StreamExt as _;
    const ROWS: usize = 200_000;
    let rows: Vec<Value> = (0..ROWS)
        .map(|i| {
            json!([
                i.to_string(),
                format!("name-{i}"),
                format!("{}.5", i),
                (i % 2 == 0).to_string()
            ])
        })
        .collect();
    let cols = [
        ("id", "LONG"),
        ("s", "STRING"),
        ("d", "DOUBLE"),
        ("b", "BOOLEAN"),
    ];
    let server = serve(&cols, Value::Array(rows)).await;
    let ctx = HashMap::new();
    let mut best_rows = f64::MAX;
    let mut best_scalar = f64::MAX;
    for _ in 0..5 {
        let src = source(&server.uri(), 10_000, true);
        let t = std::time::Instant::now();
        let mut n = 0usize;
        let mut st = src.stream_pages(&ctx, 10_000);
        while let Some(p) = st.next().await {
            n += p.expect("page").records.len();
        }
        assert_eq!(n, ROWS);
        best_rows = best_rows.min(t.elapsed().as_secs_f64());

        let t = std::time::Instant::now();
        let pages = scalar_pages(&src).await;
        let n: usize = pages
            .iter()
            .map(|p| match p {
                ScalarReadPage::Batch(b) => b.batch.num_rows(),
                ScalarReadPage::Rows(r) => r.records.len(),
            })
            .sum();
        assert_eq!(n, ROWS);
        best_scalar = best_scalar.min(t.elapsed().as_secs_f64());
    }
    let ratio = best_rows / best_scalar;
    println!(
        "databricks scalar/rows speedup: {ratio:.2}x (rows {best_rows:.3}s, scalar {best_scalar:.3}s)"
    );
    assert!(
        ratio >= 1.2,
        "scalar read is {ratio:.2}x the row read; below the 1.2x gate"
    );
}
