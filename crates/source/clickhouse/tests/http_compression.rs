//! `http_compression: true` asks for a gzip body and decodes it; a truncated
//! compressed stream fails the read instead of yielding a short result. (Bytes
//! after the last gzip frame are not detected: the client's transparent decoder
//! ignores them; see the parked item in #1104.)

use std::io::Write;

use faucet_core::Source as _;
use faucet_source_clickhouse::{ClickHouseSource, ClickHouseSourceConfig};
use wiremock::matchers::{method, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BODY: &str = "[\"id\",\"v\"]\n[\"UInt32\",\"String\"]\n[1,\"a\"]\n[2,\"b\"]\n";

fn gzip(text: &str) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(text.as_bytes()).unwrap();
    enc.finish().unwrap()
}

async fn server(body: Vec<u8>, require_setting: bool) -> MockServer {
    let server = MockServer::start().await;
    let mut mock = Mock::given(method("POST"));
    if require_setting {
        mock = mock.and(query_param("enable_http_compression", "1"));
    }
    mock.respond_with(
        ResponseTemplate::new(200)
            .insert_header("Content-Encoding", "gzip")
            .set_body_bytes(body),
    )
    .mount(&server)
    .await;
    server
}

fn source(server: &MockServer, compression: bool) -> ClickHouseSource {
    let mut cfg = ClickHouseSourceConfig::new(server.uri(), "SELECT id, v FROM t");
    cfg.http_compression = compression;
    ClickHouseSource::new(cfg).unwrap()
}

#[tokio::test]
async fn a_compressed_body_decodes_to_the_same_rows() {
    let srv = server(gzip(BODY), true).await;
    let rows = source(&srv, true).fetch_all().await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["v"], "b");
}

#[tokio::test]
async fn the_setting_is_not_sent_unless_enabled() {
    let srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(query_param("enable_http_compression", "1"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&srv)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string(BODY))
        .mount(&srv)
        .await;
    assert_eq!(source(&srv, false).fetch_all().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_truncated_compressed_stream_fails_the_read() {
    let mut body = gzip(BODY);
    body.truncate(body.len() - 6);
    let srv = server(body, true).await;
    assert!(source(&srv, true).fetch_all().await.is_err());
}
