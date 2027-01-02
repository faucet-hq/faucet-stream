//! `response_format: csv | excel` (#497) — download a file body from an authed
//! REST endpoint and parse it into records, reusing the REST source's auth.

use faucet_source_rest::{Auth, PaginationStyle, ResponseFormat, RestStream, RestStreamConfig};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CSV: &str = "id,name,city\n1,Alice,NYC\n2,Bob,LA\n";

fn cfg(server: &MockServer, p: &str) -> RestStreamConfig {
    let mut c = RestStreamConfig::new(&server.uri(), p);
    c.pagination = PaginationStyle::None;
    c.max_pages = Some(1);
    c
}

#[tokio::test]
async fn csv_body_with_bearer_auth() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/export.csv"))
        .and(header("authorization", "Bearer tok"))
        .respond_with(ResponseTemplate::new(200).set_body_string(CSV))
        .mount(&server)
        .await;

    let mut c = cfg(&server, "/export.csv");
    c.response_format = ResponseFormat::Csv;
    c.auth = faucet_core::AuthSpec::Inline(Auth::Bearer {
        token: "tok".into(),
    });
    let stream = RestStream::new(c).unwrap();
    let recs = stream.fetch_all().await.unwrap();

    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0]["name"], "Alice");
    assert_eq!(recs[0]["city"], "NYC");
    assert_eq!(recs[1]["name"], "Bob");
}

#[tokio::test]
async fn csv_custom_delimiter_no_headers() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/d.csv"))
        .respond_with(ResponseTemplate::new(200).set_body_string("1;Alice\n2;Bob\n"))
        .mount(&server)
        .await;

    let mut c = cfg(&server, "/d.csv");
    c.response_format = ResponseFormat::Csv;
    c.csv_delimiter = b';';
    c.csv_has_headers = false;
    let recs = RestStream::new(c).unwrap().fetch_all().await.unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0]["column_0"], "1");
    assert_eq!(recs[0]["column_1"], "Alice");
}

#[tokio::test]
async fn csv_paginated_config_is_rejected() {
    let server = MockServer::start().await;
    let mut c = RestStreamConfig::new(&server.uri(), "/x.csv");
    c.response_format = ResponseFormat::Csv;
    c.pagination = PaginationStyle::PageNumber {
        param_name: "page".into(),
        start_page: 1,
        page_size: None,
        page_size_param: None,
    };
    let err = RestStream::new(c).map(|_| ()).unwrap_err();
    assert!(err.to_string().contains("does not paginate"), "{err}");
}

#[tokio::test]
async fn csv_records_path_is_rejected() {
    let server = MockServer::start().await;
    let mut c = cfg(&server, "/x.csv");
    c.response_format = ResponseFormat::Csv;
    c.records_path = Some("$.data".into());
    let err = RestStream::new(c).map(|_| ()).unwrap_err();
    assert!(err.to_string().contains("records_path"), "{err}");
}

#[cfg(feature = "excel")]
#[tokio::test]
async fn excel_body_named_and_default_sheet() {
    let xlsx = include_bytes!("fixtures/sample.xlsx");
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/book.xlsx"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(xlsx.to_vec()))
        .mount(&server)
        .await;

    // Default (first) sheet.
    let mut c = cfg(&server, "/book.xlsx");
    c.response_format = ResponseFormat::Excel;
    let recs = RestStream::new(c).unwrap().fetch_all().await.unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0]["id"], 1.0); // Excel numbers are floats
    assert_eq!(recs[0]["name"], "Alice");
    assert_eq!(recs[0]["active"], true);
    assert_eq!(recs[0]["score"], 9.5);

    // Named second sheet.
    let mut c = cfg(&server, "/book.xlsx");
    c.response_format = ResponseFormat::Excel;
    c.excel_sheet = Some("Extra".into());
    let recs = RestStream::new(c).unwrap().fetch_all().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0]["k"], "x");
    assert_eq!(recs[0]["v"], 42.0);
}

#[cfg(feature = "excel")]
#[tokio::test]
async fn excel_body_header_uses_worksheet_coordinates() {
    let mut book = rust_xlsxwriter::Workbook::new();
    let sheet = book.add_worksheet().set_name("Data").unwrap();
    sheet.write_string(2, 0, "id").unwrap();
    sheet.write_number(3, 0, 11).unwrap();
    sheet.write_number(4, 0, 22).unwrap();
    book.add_worksheet().set_name("Empty").unwrap();

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/headers.xlsx"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(book.save_to_buffer().unwrap()))
        .mount(&server)
        .await;

    let mut config = cfg(&server, "/headers.xlsx");
    config.response_format = ResponseFormat::Excel;
    for header_row in [0, 2] {
        config.excel_header_row = header_row;
        let records = RestStream::new(config.clone())
            .unwrap()
            .fetch_all()
            .await
            .unwrap();
        assert_eq!(
            records,
            vec![
                serde_json::json!({"id": 11.0}),
                serde_json::json!({"id": 22.0})
            ]
        );
    }
    for (header_row, reason) in [(1, "is blank"), (5, "is beyond")] {
        config.excel_header_row = header_row;
        let err = RestStream::new(config.clone())
            .unwrap()
            .fetch_all()
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains(&format!("header_row {header_row} {reason}")),
            "{err}"
        );
    }
    config.excel_sheet = Some("Empty".into());
    let records = RestStream::new(config).unwrap().fetch_all().await.unwrap();
    assert!(records.is_empty(), "{records:?}");
}

/// #789 FILE-07: a date-formatted cell arrives as a date, not its serial.
#[cfg(feature = "excel")]
#[tokio::test]
async fn excel_date_cells_arrive_as_dates() {
    use rust_xlsxwriter::{ExcelDateTime, Format, Workbook};
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    ws.write_string(0, 0, "day").unwrap();
    ws.write_string(0, 1, "at").unwrap();
    ws.write_datetime_with_format(
        1,
        0,
        ExcelDateTime::from_ymd(2023, 3, 15).unwrap(),
        &Format::new().set_num_format("yyyy-mm-dd"),
    )
    .unwrap();
    ws.write_datetime_with_format(
        1,
        1,
        ExcelDateTime::parse_from_str("2023-03-15 12:30:00").unwrap(),
        &Format::new().set_num_format("yyyy-mm-dd hh:mm"),
    )
    .unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/dates.xlsx"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(wb.save_to_buffer().unwrap()))
        .mount(&server)
        .await;
    let mut c = cfg(&server, "/dates.xlsx");
    c.response_format = ResponseFormat::Excel;
    let recs = RestStream::new(c).unwrap().fetch_all().await.unwrap();
    assert_eq!(recs[0]["day"], "2023-03-15");
    assert_eq!(recs[0]["at"], "2023-03-15T12:30:00");
}

#[tokio::test]
async fn server_error_surfaces() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/x.csv"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let mut c = cfg(&server, "/x.csv");
    c.response_format = ResponseFormat::Csv;
    let err = RestStream::new(c).unwrap().fetch_all().await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::HttpStatus { status, .. } if status == 500),
        "{err}"
    );
}

/// #624 — a whole-file CSV download must reach the pipeline as **bounded**
/// pages, not one page holding the entire sheet.
///
/// The bytes are inherently whole (there is no ranged parse of a CSV over
/// HTTP), but the parsed `Vec<Value>` — which is where the 15–20× JSON
/// overhead lives — does not have to be.
#[tokio::test]
async fn a_large_csv_file_arrives_as_bounded_pages() {
    use futures::StreamExt as _;

    let mut body = String::from("id,name\n");
    for i in 0..250 {
        body.push_str(&format!("{i},row-{i}\n"));
    }
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/big.csv"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;

    let mut c = cfg(&server, "/big.csv");
    c.response_format = ResponseFormat::Csv;
    let stream = RestStream::new(c).unwrap();

    let ctx = std::collections::HashMap::new();
    let mut pages = <RestStream as faucet_core::Source>::stream_pages(&stream, &ctx, 100);
    let mut sizes = Vec::new();
    let mut records = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        if page.records.is_empty() {
            continue; // a trailing bookmark-only checkpoint
        }
        sizes.push(page.records.len());
        records.extend(page.records);
    }

    assert_eq!(
        sizes,
        vec![100, 100, 50],
        "250 rows at batch_size 100 must arrive as bounded pages, not one page \
         of 250 — sizes were {sizes:?}"
    );
    assert_eq!(records.len(), 250, "no row lost at a chunk boundary");
    assert_eq!(records[0]["name"], "row-0");
    assert_eq!(records[249]["name"], "row-249");
}

/// The `0` sentinel keeps the whole-file-in-one-page behaviour, so a config
/// that deliberately wants one page still gets it.
#[tokio::test]
async fn a_zero_batch_size_keeps_the_file_in_one_page() {
    use futures::StreamExt as _;

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/small.csv"))
        .respond_with(ResponseTemplate::new(200).set_body_string(CSV))
        .mount(&server)
        .await;

    let mut c = cfg(&server, "/small.csv");
    c.response_format = ResponseFormat::Csv;
    let stream = RestStream::new(c).unwrap();

    let ctx = std::collections::HashMap::new();
    let mut pages = <RestStream as faucet_core::Source>::stream_pages(&stream, &ctx, 0);
    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        if !page.records.is_empty() {
            sizes.push(page.records.len());
        }
    }
    assert_eq!(sizes, vec![2]);
}

#[tokio::test]
async fn a_repeated_csv_header_fails_instead_of_dropping_a_column() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/dup.csv"))
        .respond_with(ResponseTemplate::new(200).set_body_string("Id,Name,Name\n1,Alice,Smith\n"))
        .mount(&server)
        .await;
    let mut c = cfg(&server, "/dup.csv");
    c.response_format = ResponseFormat::Csv;
    let err = RestStream::new(c)
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("\"Name\" repeats"), "{err}");
}

#[cfg(feature = "excel")]
#[tokio::test]
async fn a_repeated_excel_header_fails_instead_of_dropping_a_column() {
    use rust_xlsxwriter::Workbook;
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    for (col, v) in ["id", "amount", "amount"].iter().enumerate() {
        ws.write_string(0, col as u16, *v).unwrap();
        ws.write_string(1, col as u16, "1").unwrap();
    }
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/dup.xlsx"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(wb.save_to_buffer().unwrap()))
        .mount(&server)
        .await;
    let mut c = cfg(&server, "/dup.xlsx");
    c.response_format = ResponseFormat::Excel;
    let err = RestStream::new(c)
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Excel header \"amount\" repeats"), "{err}");
}

/// API-CONN-L5: a body past the 1 MiB offload threshold parses to the same
/// records as a small one, for JSON and JSONL, and a malformed large body
/// fails with the inline parser's error.
#[tokio::test]
async fn large_json_and_jsonl_bodies_parse_off_the_worker_with_the_same_result() {
    let server = MockServer::start().await;
    let n = faucet_core::http::BLOCKING_DECODE_BYTES / 20;
    let rows: Vec<serde_json::Value> = (0..n)
        .map(|i| serde_json::json!({"id": i, "n": "abcdefgh"}))
        .collect();
    let json = serde_json::to_vec(&rows).unwrap();
    assert!(json.len() >= faucet_core::http::BLOCKING_DECODE_BYTES);
    let jsonl: String = rows.iter().map(|r| format!("{r}\n")).collect();
    assert!(jsonl.len() >= faucet_core::http::BLOCKING_DECODE_BYTES);
    Mock::given(method("GET"))
        .and(path("/big.json"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(json.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/big.jsonl"))
        .respond_with(ResponseTemplate::new(200).set_body_string(jsonl))
        .mount(&server)
        .await;
    let mut broken = json;
    broken.truncate(faucet_core::http::BLOCKING_DECODE_BYTES + 3);
    Mock::given(method("GET"))
        .and(path("/broken.json"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(broken.clone()))
        .mount(&server)
        .await;

    let got = RestStream::new(cfg(&server, "/big.json"))
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(got, rows);

    let mut c = cfg(&server, "/big.jsonl");
    c.response_format = ResponseFormat::Jsonl;
    let got = RestStream::new(c).unwrap().fetch_all().await.unwrap();
    assert_eq!(got, rows);

    let inline = faucet_core::fidelity::from_slice(&broken)
        .unwrap_err()
        .to_string();
    let err = RestStream::new(cfg(&server, "/broken.json"))
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains(&inline), "{err} vs {inline}");
}
