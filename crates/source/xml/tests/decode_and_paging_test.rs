//! Integration tests for the XML source's response-decode pipeline (#540) and
//! body-cursor pagination (#544), driven through the real HTTP path via wiremock.

use base64::Engine;
use faucet_core::Source;
use faucet_source_xml::config::XmlPagination;
use faucet_source_xml::decode::{DecodeStep, ParseFormat, ParseSpec, SimpleStep};
use faucet_source_xml::{XmlStream, XmlStreamConfig};
use std::collections::HashMap;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// #540: a SOAP response carrying a base64-encoded CSV inside `<reportBytes>` is
/// decoded (extract → base64 → parse csv) into records through the HTTP path.
#[tokio::test]
async fn decode_pipeline_base64_csv_over_http() {
    let server = MockServer::start().await;
    let csv = b"id,name\n1,alice\n2,bob\n";
    let b64 = base64::engine::general_purpose::STANDARD.encode(csv);
    let body = format!(
        "<soap:Envelope><soap:Body><runReportResponse><runReportReturn>\
         <reportBytes>{b64}</reportBytes></runReportReturn></runReportResponse>\
         </soap:Body></soap:Envelope>"
    );
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;

    let mut config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "runReportResponse.runReportReturn.reportBytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            },
        ]);
    config.batch_size = 0;
    let stream = XmlStream::new(config);

    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["id"], "1");
    assert_eq!(records[0]["name"], "alice");
    assert_eq!(records[1]["name"], "bob");
}

/// #544: body-cursor pagination reads a `resultId` from the response and re-POSTs
/// a `readMore` body carrying it. The second page's mock only matches when the
/// token was injected, so a green test proves the token round-tripped.
#[tokio::test]
async fn body_cursor_pagination_walks_two_pages() {
    let server = MockServer::start().await;

    // Page 1: initial readByQuery → one row + a continuation token.
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("readByQuery"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            "<response><data><row><id>1</id></row></data><resultId>TOK-42</resultId></response>",
        ))
        .mount(&server)
        .await;

    // Page 2: only matches if the request body carried the token (readMore + TOK-42).
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("readMore"))
        .and(body_string_contains("TOK-42"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("<response><data><row><id>2</id></row></data></response>"),
        )
        .mount(&server)
        .await;

    let config = XmlStreamConfig::new(server.uri(), "/gw")
        .method(reqwest::Method::POST)
        .body("<readByQuery><object>GLDETAIL</object></readByQuery>")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::BodyCursor {
            next_token_path: "resultId".into(),
            next_body: "<readMore><resultId>${next_token}</resultId></readMore>".into(),
        });
    let stream = XmlStream::new(config);

    let records = stream.fetch_all().await.unwrap();
    assert_eq!(records.len(), 2, "both pages should be fetched");
    assert_eq!(records[0]["id"], "1");
    assert_eq!(records[1]["id"], "2");
}

/// #544 termination: an absent token on the first page stops after one page.
#[tokio::test]
async fn body_cursor_stops_when_no_token() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("<response><data><row><id>1</id></row></data></response>"),
        )
        .mount(&server)
        .await;

    let config = XmlStreamConfig::new(server.uri(), "/gw")
        .method(reqwest::Method::POST)
        .body("<readByQuery/>")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::BodyCursor {
            next_token_path: "resultId".into(),
            next_body: "<readMore><resultId>${next_token}</resultId></readMore>".into(),
        });
    let records = XmlStream::new(config)
        .fetch_with_context(&HashMap::new())
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}

/// An XML document inside the response keeps its attributes when parsed.
#[tokio::test]
async fn decode_pipeline_parses_xml_with_attributes() {
    let server = MockServer::start().await;
    let inner = r#"<rows><row id="1" kind="a"/><row id="2" kind="b"/></rows>"#;
    let b64 = base64::engine::general_purpose::STANDARD.encode(inner);
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(format!("<r><payload>{b64}</payload></r>")),
        )
        .mount(&server)
        .await;
    let mut config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<q/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "payload".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Xml,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            },
        ]);
    config.batch_size = 0;
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    let text = serde_json::to_string(&records).unwrap();
    for needle in ["\"@id\":\"1\"", "\"@kind\":\"b\""] {
        assert!(text.contains(needle), "{needle} in {text}");
    }
}

/// API-25: parent-record values and the body-cursor token are XML-escaped in
/// the request body, so `A&B Ltd` and markup-bearing values stay data.
#[tokio::test]
async fn body_values_are_xml_escaped() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("<name>A&amp;B Ltd</name>"))
        .and(body_string_contains("<f>&lt;/f&gt;&lt;x&gt;{id}</f>"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            "<response><data><row><id>1</id></row></data><resultId>a&amp;b&lt;</resultId></response>",
        ))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("<resultId>a&amp;b&lt;</resultId>"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("<response><data><row><id>2</id></row></data></response>"),
        )
        .mount(&server)
        .await;
    let config = XmlStreamConfig::new(server.uri(), "/gw")
        .method(reqwest::Method::POST)
        .body("<q><name>{company}</name><f>{filter}</f></q>")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::BodyCursor {
            next_token_path: "resultId".into(),
            next_body: "<readMore><resultId>${next_token}</resultId></readMore>".into(),
        });
    let ctx: HashMap<String, serde_json::Value> = [
        ("company".to_string(), serde_json::json!("A&B Ltd")),
        ("filter".to_string(), serde_json::json!("</f><x>{id}")),
        ("id".to_string(), serde_json::json!("SHOULD-NOT-APPEAR")),
    ]
    .into_iter()
    .collect();
    let records = XmlStream::new(config)
        .fetch_with_context(&ctx)
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}

/// API-31: body-cursor paging yields each HTTP page as it arrives instead of
/// buffering the whole run first.
#[tokio::test]
async fn body_cursor_pages_stream_before_the_next_request() {
    use futures::StreamExt;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("readByQuery"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            "<response><data><row><id>1</id></row></data><resultId>T1</resultId></response>",
        ))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .and(body_string_contains("readMore"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string("<response><data><row><id>2</id></row></data></response>"),
        )
        .mount(&server)
        .await;
    let mut config = XmlStreamConfig::new(server.uri(), "/gw")
        .method(reqwest::Method::POST)
        .body("<readByQuery/>")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::BodyCursor {
            next_token_path: "resultId".into(),
            next_body: "<readMore>${next_token}</readMore>".into(),
        });
    config.batch_size = 1;
    let stream = XmlStream::new(config);
    let ctx = HashMap::new();
    let mut pages = stream.stream_pages(&ctx, 1);
    let first = pages.next().await.unwrap().unwrap();
    assert_eq!(first.records[0]["id"], "1");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    let second = pages.next().await.unwrap().unwrap();
    assert_eq!(second.records[0]["id"], "2");
    assert!(pages.next().await.is_none());
}

/// A gzipped, base64-wrapped CSV report decodes through every step.
#[tokio::test]
async fn decode_pipeline_gunzips_a_compressed_report() {
    use std::io::Write as _;
    let server = MockServer::start().await;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"id,name\n1,alice\n").unwrap();
    let b64 = base64::engine::general_purpose::STANDARD.encode(gz.finish().unwrap());
    let body = format!("<r><bytes>{b64}</bytes></r>");
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;
    let config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "bytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Simple(SimpleStep::Gunzip),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            },
        ]);
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["name"], "alice");
}

/// A SOAP fault answered to a decode-pipeline request is a fault, not a
/// decode failure: zero records under `fault_as_error: false`.
#[tokio::test]
async fn a_soap_fault_is_detected_before_the_decode_pipeline() {
    let server = MockServer::start().await;
    let fault = "<Envelope xmlns=\"http://schemas.xmlsoap.org/soap/envelope/\"><Body>\
         <Fault><faultstring>busy</faultstring></Fault></Body></Envelope>";
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(ResponseTemplate::new(200).set_body_string(fault))
        .mount(&server)
        .await;
    let config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .with_soap(faucet_source_xml::SoapConfig {
            body_inner: Some("<runReport/>".into()),
            fault_as_error: false,
            ..Default::default()
        })
        .decode(vec![
            DecodeStep::Extract {
                extract: "runReportResponse.reportBytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
        ]);
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    assert!(records.is_empty());
}

/// #789 API-40: Excel date, datetime and duration cells — including one used
/// as a header — arrive as ISO text through the HTTP decode path, not as their
/// serial numbers.
#[cfg(feature = "excel")]
#[tokio::test]
async fn decode_pipeline_renders_excel_dates_as_iso_text() {
    use rust_xlsxwriter::{ExcelDateTime, Format, Workbook};

    let day = Format::new().set_num_format("yyyy-mm-dd");
    let stamp = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
    let span = Format::new().set_num_format("[h]:mm:ss");
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    ws.write_string(0, 0, "day").unwrap();
    ws.write_string(0, 1, "at").unwrap();
    ws.write_string(0, 2, "took").unwrap();
    ws.write_datetime_with_format(0, 3, ExcelDateTime::from_ymd(2024, 1, 31).unwrap(), &day)
        .unwrap();
    ws.write_datetime_with_format(1, 0, ExcelDateTime::from_ymd(2023, 3, 15).unwrap(), &day)
        .unwrap();
    ws.write_datetime_with_format(
        1,
        1,
        ExcelDateTime::parse_from_str("2023-03-15 12:30:00").unwrap(),
        &stamp,
    )
    .unwrap();
    ws.write_number_with_format(1, 2, 1.5, &span).unwrap();
    ws.write_number(1, 3, 7).unwrap();
    let xlsx = wb.save_to_buffer().unwrap();

    let b64 = base64::engine::general_purpose::STANDARD.encode(xlsx);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/report"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(format!("<report><bytes>{b64}</bytes></report>")),
        )
        .mount(&server)
        .await;

    let mut config = XmlStreamConfig::new(server.uri(), "/report").decode(vec![
        DecodeStep::Extract {
            extract: "report.bytes".into(),
        },
        DecodeStep::Simple(SimpleStep::Base64),
        DecodeStep::Parse {
            parse: ParseSpec {
                format: ParseFormat::Xlsx,
                records_path: None,
                delimiter: None,
                has_headers: true,
                sheet: None,
                header_row: 0,
            },
        },
    ]);
    config.batch_size = 0;
    let records = XmlStream::new(config).fetch_all().await.unwrap();

    assert_eq!(records.len(), 1, "{records:?}");
    let row = &records[0];
    assert_eq!(row["day"], "2023-03-15");
    assert_eq!(row["at"], "2023-03-15T12:30:00");
    assert_eq!(row["took"], "PT129600S", "1.5 days as an ISO 8601 duration");
    assert_eq!(
        row["2024-01-31"], 7.0,
        "a date header is named by its ISO date"
    );
}

#[cfg(feature = "excel")]
#[tokio::test]
async fn decode_pipeline_uses_absolute_excel_header_rows_and_accepts_empty_sheets() {
    let mut book = rust_xlsxwriter::Workbook::new();
    let sheet = book.add_worksheet().set_name("Data").unwrap();
    sheet.write_string(2, 0, "id").unwrap();
    sheet.write_number(3, 0, 11).unwrap();
    sheet.write_number(4, 0, 22).unwrap();
    book.add_worksheet().set_name("Empty").unwrap();
    let b64 = base64::engine::general_purpose::STANDARD.encode(book.save_to_buffer().unwrap());

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/headers"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(format!("<report><bytes>{b64}</bytes></report>")),
        )
        .mount(&server)
        .await;

    let data = vec![
        serde_json::json!({"id": 11.0}),
        serde_json::json!({"id": 22.0}),
    ];
    for (sheet, header_row, expected) in [
        ("Data", 0, Ok(data.as_slice())),
        ("Data", 2, Ok(data.as_slice())),
        ("Data", 1, Err("header_row 1 is blank")),
        ("Data", 5, Err("header_row 5 is beyond")),
        ("Empty", 2, Ok(&[])),
    ] {
        let config = XmlStreamConfig::new(server.uri(), "/headers").decode(vec![
            DecodeStep::Extract {
                extract: "report.bytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Xlsx,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: Some(sheet.into()),
                    header_row,
                },
            },
        ]);
        let result = XmlStream::new(config).fetch_all().await;
        match expected {
            Ok(records) => assert_eq!(result.unwrap(), records),
            Err(reason) => {
                let err = result.unwrap_err().to_string();
                assert!(err.contains(reason), "{err}");
            }
        }
    }
}

/// A zipped JSON report member keeps its numbers exact: an integer beyond
/// `u64` and a decimal longer than a double stay their digits.
#[tokio::test]
async fn a_zipped_json_member_decodes_with_exact_numbers() {
    use std::io::Write as _;
    use zip::write::SimpleFileOptions;
    let server = MockServer::start().await;
    let mut cur = std::io::Cursor::new(Vec::new());
    {
        let mut zw = zip::ZipWriter::new(&mut cur);
        zw.start_file("report.json", SimpleFileOptions::default())
            .unwrap();
        zw.write_all(
            br#"{"rows":[{"id":98765432109876543210987,"amount":12345.678901234567890123,"ratio":0.25,"n":7}]}"#,
        )
        .unwrap();
        zw.finish().unwrap();
    }
    let b64 = base64::engine::general_purpose::STANDARD.encode(cur.into_inner());
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string(format!("<r><bytes>{b64}</bytes></r>")),
        )
        .mount(&server)
        .await;
    let config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "bytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Unzip {
                unzip: faucet_source_xml::decode::UnzipSpec {
                    member: Some("*.json".into()),
                },
            },
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Json,
                    records_path: Some("$.rows[*]".into()),
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            },
        ]);
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0]["id"],
        serde_json::json!("98765432109876543210987")
    );
    assert_eq!(
        records[0]["amount"],
        serde_json::json!("12345.678901234567890123")
    );
    assert_eq!(records[0]["ratio"], serde_json::json!(0.25));
    assert_eq!(records[0]["n"], serde_json::json!(7));
}

fn csv_parse() -> DecodeStep {
    DecodeStep::Parse {
        parse: ParseSpec {
            format: ParseFormat::Csv,
            records_path: None,
            delimiter: None,
            has_headers: true,
            sheet: None,
            header_row: 0,
        },
    }
}

/// `xsd:base64Binary` is commonly wrapped at 76 columns; the line breaks are
/// not part of the encoding.
#[tokio::test]
async fn decode_pipeline_accepts_line_wrapped_base64() {
    let server = MockServer::start().await;
    let csv: String = std::iter::once("id,name\n".to_string())
        .chain((0..20).map(|i| format!("{i},name-{i}\n")))
        .collect();
    let b64 = base64::engine::general_purpose::STANDARD.encode(csv.as_bytes());
    let wrapped: Vec<String> = b64
        .as_bytes()
        .chunks(76)
        .map(|c| String::from_utf8(c.to_vec()).unwrap())
        .collect();
    let body = format!(
        "<Envelope><Body><reportBytes>\r\n{}\r\n</reportBytes></Body></Envelope>",
        wrapped.join("\r\n")
    );
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(&server)
        .await;
    let mut config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "reportBytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            csv_parse(),
        ]);
    config.batch_size = 0;
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 20);
    assert_eq!(records[19]["name"], "name-19");
}

#[test]
fn a_step_after_parse_is_refused() {
    let config = XmlStreamConfig::new("http://localhost", "/report").decode(vec![
        DecodeStep::Extract {
            extract: "reportBytes".into(),
        },
        csv_parse(),
        DecodeStep::Simple(SimpleStep::Base64),
    ]);
    let err = config.validate().unwrap_err().to_string();
    assert!(
        err.contains("`parse` (step 2) must be the last step"),
        "{err}"
    );
}

#[tokio::test]
async fn a_repeated_csv_header_fails_instead_of_dropping_a_column() {
    let server = MockServer::start().await;
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"id,amount,amount\n1,10,20\n");
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "<Envelope><reportBytes>{b64}</reportBytes></Envelope>"
        )))
        .mount(&server)
        .await;
    let config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "reportBytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            csv_parse(),
        ]);
    let err = XmlStream::new(config)
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("\"amount\" repeats at columns 1 and 2"),
        "{err}"
    );
}

/// Several empty CSV header cells are named `column_<i>` (as Excel's are)
/// instead of colliding on `""`; a header that still repeats is refused.
#[tokio::test]
async fn decode_pipeline_names_empty_csv_headers() {
    let server = MockServer::start().await;
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"id,amount,,\n1,2,3,4\n");
    Mock::given(method("POST"))
        .and(path("/report"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(format!("<r><reportBytes>{b64}</reportBytes></r>")),
        )
        .mount(&server)
        .await;
    let mut config = XmlStreamConfig::new(server.uri(), "/report")
        .method(reqwest::Method::POST)
        .body("<runReport/>")
        .decode(vec![
            DecodeStep::Extract {
                extract: "reportBytes".into(),
            },
            DecodeStep::Simple(SimpleStep::Base64),
            DecodeStep::Parse {
                parse: ParseSpec {
                    format: ParseFormat::Csv,
                    records_path: None,
                    delimiter: None,
                    has_headers: true,
                    sheet: None,
                    header_row: 0,
                },
            },
        ]);
    config.batch_size = 0;
    let records = XmlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(
        records,
        vec![serde_json::json!({"id": "1", "amount": "2", "column_2": "3", "column_3": "4"})]
    );
}

fn row_page(id: u32, token: Option<&str>) -> String {
    let token = token
        .map(|t| format!("<resultId>{t}</resultId>"))
        .unwrap_or_default();
    format!("<response><data><row><id>{id}</id></row></data>{token}</response>")
}

fn body_cursor(server: &MockServer) -> XmlStreamConfig {
    XmlStreamConfig::new(server.uri(), "/gw")
        .method(reqwest::Method::POST)
        .body("<readByQuery/>")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::BodyCursor {
            next_token_path: "resultId".into(),
            next_body: "<readMore><resultId>${next_token}</resultId></readMore>".into(),
        })
}

/// A body cursor that loops back to an earlier one (A → B → A) fails the run
/// instead of reading the same pages forever.
#[tokio::test]
async fn a_body_cursor_that_loops_back_fails() {
    let server = MockServer::start().await;
    for (needle, id, next) in [("readByQuery", 1, "A"), (">A<", 2, "B"), (">B<", 3, "A")] {
        Mock::given(method("POST"))
            .and(path("/gw"))
            .and(body_string_contains(needle))
            .respond_with(ResponseTemplate::new(200).set_body_string(row_page(id, Some(next))))
            .mount(&server)
            .await;
    }
    let err = XmlStream::new(body_cursor(&server))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("repeated an earlier cursor"), "{err}");
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

/// The cursor just used coming back still ends paging normally.
#[tokio::test]
async fn a_body_cursor_echoing_the_one_just_used_ends_paging() {
    let server = MockServer::start().await;
    for (needle, id, next) in [("readByQuery", 1, "A"), (">A<", 2, "A")] {
        Mock::given(method("POST"))
            .and(path("/gw"))
            .and(body_string_contains(needle))
            .respond_with(ResponseTemplate::new(200).set_body_string(row_page(id, Some(next))))
            .mount(&server)
            .await;
    }
    let records = XmlStream::new(body_cursor(&server))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}

fn page_number(server: &MockServer) -> XmlStreamConfig {
    XmlStreamConfig::new(server.uri(), "/list")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::PageNumber {
            param_name: "page".into(),
            start_page: 1,
            page_size: None,
            page_size_param: None,
            stop_when_short: false,
        })
}

/// A server alternating between two pages fails the run; with
/// `allow_repeated_pages` and `max_pages` it is paged past to the cap.
#[tokio::test]
async fn alternating_pages_fail_unless_repeats_are_allowed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(move |req: &wiremock::Request| {
            let page: u32 = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "page")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(1);
            ResponseTemplate::new(200).set_body_string(row_page(page % 2, None))
        })
        .mount(&server)
        .await;
    let err = XmlStream::new(page_number(&server))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("identical to an earlier, non-adjacent page"),
        "{err}"
    );

    let records = XmlStream::new(page_number(&server).allow_repeated_pages(true).max_pages(5))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 5);
}

/// A 200 response that lacks the records' container (an error document)
/// fails the run; `allow_missing_records_path` accepts it as empty, and an
/// empty container still ends paging normally.
#[tokio::test]
async fn a_response_without_the_records_container_fails() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .and(wiremock::matchers::query_param("page", "1"))
        .respond_with(ResponseTemplate::new(200).set_body_string(row_page(1, None)))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .and(wiremock::matchers::query_param("page", "2"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string("<Error><Code>RATE</Code></Error>"),
        )
        .mount(&server)
        .await;
    let err = XmlStream::new(page_number(&server))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("has no `response.data` element"), "{err}");

    let records = XmlStream::new(page_number(&server).allow_missing_records_path(true))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);

    let empty = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .and(wiremock::matchers::query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<response><data/></response>"))
        .mount(&empty)
        .await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(ResponseTemplate::new(200).set_body_string(row_page(1, None)))
        .mount(&empty)
        .await;
    let records = XmlStream::new(page_number(&empty))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}

fn offset_cfg(server: &MockServer, stop_when_short: bool) -> XmlStreamConfig {
    XmlStreamConfig::new(server.uri(), "/list")
        .records_element_path("response.data.row")
        .pagination(XmlPagination::Offset {
            offset_param: "offset".into(),
            limit_param: "limit".into(),
            limit: 2,
            stop_when_short,
        })
}

fn two_rows(id: u32) -> String {
    format!(
        "<response><data><row><id>{id}</id></row><row><id>{}</id></row></data></response>",
        id + 1
    )
}

/// R91: identical pages under advancing body-cursor tokens are all read.
#[tokio::test]
async fn body_cursor_reads_identical_pages_with_advancing_tokens() {
    let server = MockServer::start().await;
    for (needle, next) in [
        ("readByQuery", Some("t1")),
        (">t1<", Some("t2")),
        (">t2<", Some("t3")),
        (">t3<", None),
    ] {
        let body = if next.is_some() {
            row_page(7, next)
        } else {
            row_page(8, None)
        };
        Mock::given(method("POST"))
            .and(path("/gw"))
            .and(body_string_contains(needle))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&server)
            .await;
    }
    let records = XmlStream::new(body_cursor(&server))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        records.len(),
        4,
        "identical pages are not dropped: {records:?}"
    );
}

#[tokio::test]
async fn body_cursor_constant_token_ends() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/gw"))
        .respond_with(ResponseTemplate::new(200).set_body_string(row_page(1, Some("same"))))
        .mount(&server)
        .await;
    let records = XmlStream::new(body_cursor(&server))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}

/// A short page ends Offset paging under `stop_when_short` before the repeat
/// guard looks at it.
#[tokio::test]
async fn xml_offset_short_page_with_stop_when_short_ends_before_the_guard() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(move |req: &wiremock::Request| {
            let off: u32 = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "offset")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0);
            let body = if off == 0 {
                two_rows(0)
            } else {
                row_page(0, None)
            };
            ResponseTemplate::new(200).set_body_string(body)
        })
        .mount(&server)
        .await;
    // Offset 2 returns one row that looks like page one's first row but is a
    // different page: a short page, so paging ends cleanly.
    let records = XmlStream::new(offset_cfg(&server, true))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 3);
}

#[tokio::test]
async fn xml_offset_adjacent_identical_errors() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(ResponseTemplate::new(200).set_body_string(two_rows(0)))
        .mount(&server)
        .await;
    let err = XmlStream::new(offset_cfg(&server, false))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Rows may be unread"), "{err}");
}

#[tokio::test]
async fn xml_offset_ignored_by_server_without_stop_when_short_errors() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(ResponseTemplate::new(200).set_body_string(two_rows(5)))
        .mount(&server)
        .await;
    assert!(
        XmlStream::new(offset_cfg(&server, false))
            .fetch_all()
            .await
            .is_err()
    );
}

#[tokio::test]
async fn xml_offset_adjacent_identical_with_flag_reads_all_up_to_max_pages() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(ResponseTemplate::new(200).set_body_string(two_rows(0)))
        .mount(&server)
        .await;
    let records = XmlStream::new(
        offset_cfg(&server, false)
            .allow_repeated_pages(true)
            .max_pages(3),
    )
    .fetch_all()
    .await
    .unwrap();
    assert_eq!(records.len(), 6);
}

#[tokio::test]
async fn xml_offset_distinct_pages_unchanged() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(move |req: &wiremock::Request| {
            let off: u32 = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "offset")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0);
            let body = match off {
                0 | 2 => two_rows(off),
                _ => "<response><data></data></response>".to_string(),
            };
            ResponseTemplate::new(200).set_body_string(body)
        })
        .mount(&server)
        .await;
    let records = XmlStream::new(offset_cfg(&server, false))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 4);
}

/// A page-number echo stops quietly with a warning and counts the stop.
#[tokio::test]
async fn xml_page_number_echo_stops_warns_and_counts() {
    use faucet_core::observability::{RoundtripRecorder, RoundtripSide};
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(ResponseTemplate::new(200).set_body_string(row_page(1, None)))
        .mount(&server)
        .await;
    let source = XmlStream::new(page_number(&server));
    source.set_roundtrip_recorder(std::sync::Arc::new(RoundtripRecorder::new(
        RoundtripSide::Source,
        "p",
        "r",
        "xml",
    )));
    let records = source.fetch_all().await.unwrap();
    assert_eq!(records.len(), 1, "only the first page is emitted");
}

#[tokio::test]
async fn xml_page_number_clamp_stops_and_warns() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/list"))
        .respond_with(move |req: &wiremock::Request| {
            let page: u32 = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "page")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(1);
            ResponseTemplate::new(200).set_body_string(row_page(page.min(2), None))
        })
        .mount(&server)
        .await;
    let records = XmlStream::new(page_number(&server))
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        records.len(),
        2,
        "pages 1 and 2, then the clamped echo stops"
    );
}
