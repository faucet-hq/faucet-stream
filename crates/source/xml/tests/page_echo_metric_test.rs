//! A page-number echo stop is counted in `faucet_source_page_echo_stops_total`
//! (its own binary: the debugging recorder is process-global).

use faucet_core::Source;
use faucet_core::observability::{RoundtripRecorder, RoundtripSide};
use faucet_source_xml::config::XmlPagination;
use faucet_source_xml::{XmlStream, XmlStreamConfig};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use std::sync::Arc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn a_page_number_echo_is_counted() {
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    metrics::set_global_recorder(recorder).expect("only recorder in this binary");

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("<response><data><row><id>1</id></row></data></response>"),
        )
        .mount(&server)
        .await;
    let cfg = XmlStreamConfig::new(server.uri(), "/list")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::PageNumber {
            param_name: "page".into(),
            start_page: 1,
            page_size: None,
            page_size_param: None,
            stop_when_short: false,
        });
    let source = XmlStream::new(cfg);
    source.set_roundtrip_recorder(Arc::new(RoundtripRecorder::new(
        RoundtripSide::Source,
        "p",
        "echo",
        "xml",
    )));
    let records = source.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);

    let total: u64 = snap
        .snapshot()
        .into_vec()
        .iter()
        .filter(|(k, _, _, _)| {
            k.key().name() == "faucet_source_page_echo_stops_total"
                && k.key()
                    .labels()
                    .any(|l| l.key() == "style" && l.value() == "page_number")
                && k.key().labels().any(|l| l.value() == "echo")
        })
        .map(|(_, _, _, v)| match v {
            DebugValue::Counter(c) => *c,
            _ => 0,
        })
        .sum();
    assert_eq!(total, 1);
}
