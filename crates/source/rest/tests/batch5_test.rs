//! #1168 batch 5 (REST): async-job locator walk, repeated-page guards, buffered
//! bookmarks, discovery retries and links, the retry-matcher budget, typed
//! body cursors and OData key bounds, all over wiremock.

use faucet_core::Source;
use faucet_source_rest::{PaginationStyle, RestStream, RestStreamConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

// ── Async-job locator walk (R68, R69) ───────────────────────────────────────

fn job_json(fetch_extra: Value) -> Value {
    let mut fetch = json!({
        "method": "GET",
        "url": "/jobs/${job_id}/result",
        "locator_header": "X-Locator",
        "locator_param": "loc",
        "records_path": "$.records[*]"
    });
    for (k, v) in fetch_extra.as_object().unwrap() {
        fetch[k] = v.clone();
    }
    json!({
        "submit": { "method": "POST", "url": "/jobs", "json": { "query": "SELECT Id FROM Lead" } },
        "job_id": "$.id",
        "poll": { "url": "/jobs/${job_id}", "interval_secs": 0, "timeout_secs": 30 },
        "status": { "path": "$.state", "success": ["Complete"], "failure": ["Failed"] },
        "fetch": fetch
    })
}

async fn mount_job(
    server: &MockServer,
    respond: impl Fn(Option<String>) -> ResponseTemplate + Send + Sync + 'static,
) {
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "j1" })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/jobs/j1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "state": "Complete" })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/jobs/j1/result"))
        .respond_with(move |req: &Request| {
            let loc = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "loc")
                .map(|(_, v)| v.into_owned());
            respond(loc)
        })
        .mount(server)
        .await;
}

fn page_with(locator: Option<&str>, id: u32) -> ResponseTemplate {
    let t = ResponseTemplate::new(200).set_body_json(json!({ "records": [{ "id": id }] }));
    match locator {
        Some(l) => t.insert_header("X-Locator", l),
        None => t,
    }
}

fn job_config(server: &MockServer, fetch_extra: Value) -> RestStreamConfig {
    let mut cfg = RestStreamConfig::new(&server.uri(), "");
    cfg.async_job = Some(serde_json::from_value(job_json(fetch_extra)).unwrap());
    cfg
}

/// A→B→A: the walk fails instead of reading the same pages forever.
#[tokio::test]
async fn locator_cycle_a_b_a_fails_in_row_path() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => page_with(Some("A"), 1),
        Some("A") => page_with(Some("B"), 2),
        _ => page_with(Some("A"), 3),
    })
    .await;
    let err = RestStream::new(job_config(&server, json!({})))
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("repeated an earlier locator"), "{err}");
}

/// An echoed locator on a full-table job ends the read with no bookmark.
#[tokio::test]
async fn locator_echo_full_table_succeeds_without_bookmark() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => page_with(Some("A"), 1),
        _ => page_with(Some("A"), 2),
    })
    .await;
    let source = RestStream::new(job_config(&server, json!({}))).unwrap();
    let (records, bookmark) = source.fetch_all_incremental().await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(bookmark, None);
}

#[tokio::test]
async fn locator_echo_with_locator_echo_is_end_completes() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => page_with(Some("A"), 1),
        _ => page_with(Some("A"), 2),
    })
    .await;
    let records = RestStream::new(job_config(&server, json!({ "locator_echo_is_end": true })))
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}

/// On an incremental job an echo cannot be told from a stalled server, so the
/// run fails rather than store the run-start bookmark.
#[tokio::test]
async fn locator_echo_on_incremental_job_refuses_bookmark() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => page_with(Some("A"), 1),
        _ => page_with(Some("A"), 2),
    })
    .await;
    let mut cfg = job_config(&server, json!({}));
    cfg.replication_method = faucet_core::ReplicationMethod::Incremental;
    cfg.replication_key = Some("SystemModstamp".into());
    let err = RestStream::new(cfg)
        .unwrap()
        .fetch_all_incremental()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("locator_echo_is_end"), "{err}");
}

#[tokio::test]
async fn locator_terminal_values_still_complete_with_bookmark() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => page_with(Some("A"), 1),
        _ => page_with(Some("null"), 2),
    })
    .await;
    let records = RestStream::new(job_config(&server, json!({})))
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}

/// `max_pages` caps the locator walk: a full-table job ends with the pages read.
#[tokio::test]
async fn max_pages_caps_the_locator_walk() {
    let server = MockServer::start().await;
    let n = Arc::new(AtomicUsize::new(0));
    let counter = n.clone();
    mount_job(&server, move |_| {
        let i = counter.fetch_add(1, Ordering::SeqCst);
        page_with(Some(&format!("L{i}")), i as u32)
    })
    .await;
    let mut cfg = job_config(&server, json!({}));
    cfg.max_pages = Some(3);
    let records = RestStream::new(cfg).unwrap().fetch_all().await.unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(n.load(Ordering::SeqCst), 3);
}

/// R68: a body locator needs the parsed JSON response.
#[test]
fn locator_body_with_decode_chain_is_refused_at_load() {
    let mut cfg = RestStreamConfig::new("http://x", "");
    let mut job = job_json(json!({ "locator_body": "$.next" }));
    job["fetch"]["locator_header"] = Value::Null;
    job["fetch"]
        .as_object_mut()
        .unwrap()
        .remove("locator_header");
    cfg.async_job = Some(serde_json::from_value(job).unwrap());
    cfg.decode = vec![serde_json::from_value(json!({ "extract": "a.b" })).unwrap()];
    let err = RestStream::new(cfg).err().expect("refused").to_string();
    assert!(
        err.contains("locator_body") && err.contains("locator_header"),
        "{err}"
    );
}

#[test]
fn locator_body_with_csv_format_is_refused() {
    let mut cfg = RestStreamConfig::new("http://x", "");
    let mut job = job_json(json!({ "locator_body": "$.next" }));
    job["fetch"]
        .as_object_mut()
        .unwrap()
        .remove("locator_header");
    cfg.async_job = Some(serde_json::from_value(job).unwrap());
    cfg.response_format = faucet_source_rest::ResponseFormat::Csv;
    let err = RestStream::new(cfg).err().expect("refused").to_string();
    assert!(err.contains("response_format: json"), "{err}");
}

#[tokio::test]
async fn locator_body_json_two_pages_reads_both() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| match loc.as_deref() {
        None => ResponseTemplate::new(200)
            .set_body_json(json!({ "records": [{ "id": 1 }], "next": "p2" })),
        _ => ResponseTemplate::new(200).set_body_json(json!({ "records": [{ "id": 2 }] })),
    })
    .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "");
    let mut job = job_json(json!({ "locator_body": "$.next" }));
    job["fetch"]
        .as_object_mut()
        .unwrap()
        .remove("locator_header");
    cfg.async_job = Some(serde_json::from_value(job).unwrap());
    let records = RestStream::new(cfg).unwrap().fetch_all().await.unwrap();
    assert_eq!(records.len(), 2);
}

/// A→B→A on the CSV native path fails too.
#[tokio::test]
async fn locator_cycle_a_b_a_fails_in_native_path() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| {
        let t = ResponseTemplate::new(200).set_body_string("id\n1\n");
        match loc.as_deref() {
            None => t.insert_header("X-Locator", "A"),
            Some("A") => t.insert_header("X-Locator", "B"),
            _ => t.insert_header("X-Locator", "A"),
        }
    })
    .await;
    let mut cfg = job_config(&server, json!({}));
    cfg.response_format = faucet_source_rest::ResponseFormat::Csv;
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_native(&ctx, faucet_core::NativeFormat::NdJson, 1000);
    let mut failed = None;
    while let Some(b) = batches.next().await {
        match b {
            Ok(batch) => {
                if let faucet_core::NativePayload::Stream(mut s) = batch.payload {
                    while s.next().await.is_some() {}
                }
            }
            Err(e) => {
                failed = Some(e.to_string());
                break;
            }
        }
    }
    assert!(failed.is_some_and(|e| e.contains("repeated an earlier locator")));
}

#[cfg(feature = "arrow")]
#[tokio::test]
async fn locator_cycle_a_b_a_fails_in_arrow_path() {
    let server = MockServer::start().await;
    mount_job(&server, |loc| {
        let t = ResponseTemplate::new(200).set_body_string("id\n1\n");
        match loc.as_deref() {
            None => t.insert_header("X-Locator", "A"),
            Some("A") => t.insert_header("X-Locator", "B"),
            _ => t.insert_header("X-Locator", "A"),
        }
    })
    .await;
    let mut cfg = job_config(&server, json!({}));
    cfg.response_format = faucet_source_rest::ResponseFormat::Csv;
    let stream = RestStream::new(cfg).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut batches = stream.stream_batches(&ctx, 1000);
    let mut failed = None;
    while let Some(b) = batches.next().await {
        if let Err(e) = b {
            failed = Some(e.to_string());
            break;
        }
    }
    assert!(failed.is_some_and(|e| e.contains("repeated an earlier locator")));
}

// ── Repeated pages (R284) ───────────────────────────────────────────────────

fn offset_cfg(server: &MockServer) -> RestStreamConfig {
    RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::Offset {
            offset_param: "offset".into(),
            limit_param: "limit".into(),
            limit: 2,
            total_path: None,
            rows_path: None,
            stop_when_short: false,
        })
}

async fn mount_items(server: &MockServer, respond: impl Fn(u64) -> Value + Send + Sync + 'static) {
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |req: &Request| {
            let off = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "offset")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0);
            ResponseTemplate::new(200).set_body_json(respond(off))
        })
        .mount(server)
        .await;
}

#[tokio::test]
async fn offset_adjacent_identical_pages_then_distinct_page_error() {
    let server = MockServer::start().await;
    mount_items(&server, |off| match off {
        0 | 2 => json!({ "items": [{ "id": 1 }, { "id": 2 }] }),
        _ => json!({ "items": [{ "id": 3 }] }),
    })
    .await;
    let err = RestStream::new(offset_cfg(&server))
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("identical to the previous page"), "{err}");
}

#[tokio::test]
async fn offset_adjacent_identical_with_allow_repeated_pages_reads_all() {
    let server = MockServer::start().await;
    mount_items(&server, |off| match off {
        0 | 2 => json!({ "items": [{ "id": 1 }, { "id": 2 }] }),
        4 => json!({ "items": [{ "id": 3 }] }),
        _ => json!({ "items": [] }),
    })
    .await;
    let records = RestStream::new(offset_cfg(&server).max_pages(10).allow_repeated_pages(true))
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 5);
}

/// Parents without children project to nothing, so the page fingerprint reads
/// the upstream rows named by `rows_path`: distinct parents are distinct pages.
#[tokio::test]
async fn offset_parents_without_children_uses_rows_path_fingerprint() {
    let server = MockServer::start().await;
    mount_items(&server, |off| match off {
        0 => json!({ "parents": [{ "id": 1, "children": [] }, { "id": 2, "children": [] }] }),
        2 => json!({ "parents": [{ "id": 3, "children": [] }, { "id": 4, "children": [] }] }),
        _ => json!({ "parents": [] }),
    })
    .await;
    let cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.parents[*].children[*]")
        .pagination(PaginationStyle::Offset {
            offset_param: "offset".into(),
            limit_param: "limit".into(),
            limit: 2,
            total_path: None,
            rows_path: Some("$.parents".into()),
            stop_when_short: false,
        });
    let records = RestStream::new(cfg).unwrap().fetch_all().await.unwrap();
    assert!(records.is_empty());
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

fn page_number_cfg(server: &MockServer) -> RestStreamConfig {
    RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::PageNumber {
            param_name: "page".into(),
            start_page: 1,
            page_size: None,
            page_size_param: None,
        })
}

async fn mount_clamping_pages(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |req: &Request| {
            let page: u32 = req
                .url
                .query_pairs()
                .find(|(k, _)| k == "page")
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(1);
            ResponseTemplate::new(200).set_body_json(json!({ "items": [{ "id": page.min(2) }] }))
        })
        .mount(server)
        .await;
}

#[tokio::test]
async fn page_number_clamp_echo_full_table_succeeds() {
    let server = MockServer::start().await;
    mount_clamping_pages(&server).await;
    let (records, bookmark) = RestStream::new(page_number_cfg(&server))
        .unwrap()
        .fetch_all_incremental()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(bookmark, None);
}

#[tokio::test]
async fn page_number_clamp_echo_stops_and_withholds_incremental_bookmark() {
    let server = MockServer::start().await;
    mount_clamping_pages(&server).await;
    let cfg = page_number_cfg(&server)
        .replication_method(faucet_core::ReplicationMethod::Incremental)
        .replication_key("id");
    let err = RestStream::new(cfg)
        .unwrap()
        .fetch_all_incremental()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("identical to the previous page"), "{err}");
}

// ── Buffered bookmarks (R286) ───────────────────────────────────────────────

#[tokio::test]
async fn buffered_persist_cursor_returns_cursor() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |req: &Request| {
            let after = req.url.query_pairs().any(|(k, _)| k == "after");
            if after {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "id": 2 }], "next": null }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "id": 1 }], "next": "c2" }))
            }
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::Cursor {
            next_token_path: "$.next".into(),
            param_name: "after".into(),
        });
    cfg.persist_cursor = true;
    let (records, bookmark) = RestStream::new(cfg)
        .unwrap()
        .fetch_all_incremental()
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(bookmark, Some(json!("c2")));
}

// ── Typed body cursors (R290) ───────────────────────────────────────────────

#[tokio::test]
async fn numeric_cursor_is_sent_as_a_json_number_in_the_body() {
    let server = MockServer::start().await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let s = seen.clone();
    Mock::given(method("POST"))
        .and(path("/search"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
            let after = body.get("after").cloned().unwrap_or(Value::Null);
            s.lock().unwrap().push(after.clone());
            if after.is_null() {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "results": [{ "id": 1 }], "next": 42 }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "results": [{ "id": 2 }], "next": null }))
            }
        })
        .mount(&server)
        .await;
    let cfg = RestStreamConfig::new(&server.uri(), "/search")
        .method(reqwest::Method::POST)
        .records_path("$.results[*]")
        .pagination(PaginationStyle::CursorInBody {
            next_token_path: "$.next".into(),
            body_cursor_field: "after".into(),
        });
    let records = RestStream::new(cfg).unwrap().fetch_all().await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(*seen.lock().unwrap(), vec![Value::Null, json!(42)]);
}

#[tokio::test]
async fn string_digit_cursor_stays_a_string() {
    let server = MockServer::start().await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let s = seen.clone();
    Mock::given(method("POST"))
        .and(path("/search"))
        .respond_with(move |req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
            let after = body.get("after").cloned().unwrap_or(Value::Null);
            s.lock().unwrap().push(after.clone());
            if after.is_null() {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "results": [{ "id": 1 }], "next": "42" }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "results": [{ "id": 2 }], "next": null }))
            }
        })
        .mount(&server)
        .await;
    let cfg = RestStreamConfig::new(&server.uri(), "/search")
        .method(reqwest::Method::POST)
        .records_path("$.results[*]")
        .pagination(PaginationStyle::CursorInBody {
            next_token_path: "$.next".into(),
            body_cursor_field: "after".into(),
        });
    RestStream::new(cfg).unwrap().fetch_all().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![Value::Null, json!("42")]);
}

// ── Discovery retries and links (R287, R288) ────────────────────────────────

fn recipe(server: &MockServer, base_suffix: &str, recipe: Value) -> RestStreamConfig {
    let mut cfg = RestStreamConfig::new(&format!("{}{base_suffix}", server.uri()), "/");
    cfg.discovery = Some(serde_json::from_value(recipe).unwrap());
    cfg.retry_backoff = std::time::Duration::from_millis(5);
    cfg
}

fn list_recipe() -> Value {
    json!({
        "list": { "get": "/objects", "items": "$.items[*]", "name": "$.name", "next": "$.next" },
        "emit": { "config": { "path": "/${name}" } }
    })
}

#[tokio::test]
async fn discovery_list_retries_a_transient_503() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(move |_: &Request| {
            if h.fetch_add(1, Ordering::SeqCst) == 0 {
                ResponseTemplate::new(503)
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "name": "a" }], "next": null }))
            }
        })
        .mount(&server)
        .await;
    let found = RestStream::new(recipe(&server, "", list_recipe()))
        .unwrap()
        .discover()
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn discovery_describe_retries_a_429_with_retry_after() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(move |_: &Request| {
            if h.fetch_add(1, Ordering::SeqCst) == 0 {
                ResponseTemplate::new(429).insert_header("Retry-After", "0")
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "name": "a" }], "next": null }))
            }
        })
        .mount(&server)
        .await;
    let found = RestStream::new(recipe(&server, "", list_recipe()))
        .unwrap()
        .discover()
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn discovery_4xx_is_not_retried() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(move |_: &Request| {
            h.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(404)
        })
        .mount(&server)
        .await;
    let err = RestStream::new(recipe(&server, "", list_recipe()))
        .unwrap()
        .discover()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("HTTP 404"), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn discovery_exhausted_retries_report_the_status() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let mut cfg = recipe(&server, "", list_recipe());
    cfg.max_retries = 1;
    let err = RestStream::new(cfg)
        .unwrap()
        .discover()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("HTTP 500"), "{err}");
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

/// A relative `next` resolves against the final URL of the listing, after a
/// redirect, and a nested listing resolves a bare relative link against itself.
#[tokio::test]
async fn discovery_nested_listing_relative_next_resolves_against_the_listing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v2/catalog/objects"))
        .and(wiremock::matchers::query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{ "name": "b" }], "next": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v2/catalog/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{ "name": "a" }], "next": "objects?page=2"
        })))
        .mount(&server)
        .await;
    let mut recipe_json = list_recipe();
    recipe_json["list"]["get"] = json!("/catalog/objects");
    let found = RestStream::new(recipe(&server, "/v2", recipe_json))
        .unwrap()
        .discover()
        .await
        .unwrap();
    let names: Vec<String> = found.into_iter().map(|d| d.name).collect();
    assert_eq!(names, vec!["a", "b"]);
}

#[tokio::test]
async fn discovery_next_link_after_a_redirect_uses_the_final_url() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/objects"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", "/moved/objects"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/moved/objects"))
        .and(wiremock::matchers::query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{ "name": "b" }], "next": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/moved/objects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{ "name": "a" }], "next": "?page=2"
        })))
        .mount(&server)
        .await;
    let found = RestStream::new(recipe(&server, "", list_recipe()))
        .unwrap()
        .discover()
        .await
        .unwrap();
    let names: Vec<String> = found.into_iter().map(|d| d.name).collect();
    assert_eq!(names, vec!["a", "b"]);
}

// ── OData key bounds (R291) ─────────────────────────────────────────────────

fn ledger_cfg(server: &MockServer) -> RestStreamConfig {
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
    cfg.max_retries = 0;
    cfg
}

async fn first_error(server: &MockServer, body: Value) -> Option<String> {
    Mock::given(method("GET"))
        .and(path("/Ledger"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
    let stream = RestStream::new(ledger_cfg(server)).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = <RestStream as Source>::stream_pages(&stream, &ctx, 1000);
    match pages.next().await {
        Some(Err(e)) => Some(e.to_string()),
        _ => None,
    }
}

#[tokio::test]
async fn key_bounds_without_value_array_is_an_error() {
    let server = MockServer::start().await;
    let err = first_error(&server, json!({ "error": { "code": "Busy" } })).await;
    assert!(err.is_some_and(|e| e.contains("no `value` array")));
}

#[tokio::test]
async fn key_bounds_with_non_array_value_is_an_error() {
    let server = MockServer::start().await;
    let err = first_error(&server, json!({ "value": "oops" })).await;
    assert!(err.is_some_and(|e| e.contains("no `value` array")));
}

#[tokio::test]
async fn key_bounds_empty_array_is_an_empty_entity() {
    let server = MockServer::start().await;
    assert!(first_error(&server, json!({ "value": [] })).await.is_none());
}

// ── retry_on_response budget (R289) ─────────────────────────────────────────

fn rule(value: Value) -> faucet_source_rest::RetryMatcher {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn persistent_matched_503_makes_a_bounded_number_of_requests() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |_: &Request| {
            h.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(503).set_body_string("busy")
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::None)
        .max_retries(2)
        .retry_backoff(std::time::Duration::from_millis(1));
    cfg.retry_on_response = vec![rule(json!({ "status": [503] }))];
    let err = RestStream::new(cfg).unwrap().fetch_all().await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Source(_)),
        "{err:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3, "first try plus max_retries");
}

#[tokio::test]
async fn match_then_success_still_recovers() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |_: &Request| {
            if h.fetch_add(1, Ordering::SeqCst) < 2 {
                ResponseTemplate::new(503)
            } else {
                ResponseTemplate::new(200).set_body_json(json!({ "items": [{ "id": 1 }] }))
            }
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::None)
        .max_retries(2)
        .retry_backoff(std::time::Duration::from_millis(1));
    cfg.retry_on_response = vec![rule(json!({ "status": [503] }))];
    assert_eq!(
        RestStream::new(cfg)
            .unwrap()
            .fetch_all()
            .await
            .unwrap()
            .len(),
        1
    );
}

/// A rule with a wait source keeps the deeper throttle budget, so a heavily
/// throttled source is still waited out.
#[tokio::test]
async fn eight_consecutive_matched_throttles_then_success_completes() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |_: &Request| {
            if h.fetch_add(1, Ordering::SeqCst) < 8 {
                ResponseTemplate::new(503).insert_header("Retry-After", "0")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({ "items": [{ "id": 1 }] }))
            }
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::None)
        .max_retries(2)
        .retry_backoff(std::time::Duration::from_millis(1));
    cfg.retry_on_response = vec![rule(json!({ "status": [503] }))];
    assert_eq!(
        RestStream::new(cfg)
            .unwrap()
            .fetch_all()
            .await
            .unwrap()
            .len(),
        1
    );
}

// ── Buffered bookmarks, matcher budget (R286, R289) ─────────────────────────

#[tokio::test]
async fn buffered_incremental_with_advance_from_returns_response_position() {
    use faucet_core::ReplicationBind;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/events"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "id": 1, "updated_at": "2024-07-01T00:00:00Z" }],
            "max_updated": "2024-07-15T00:00:00Z"
        })))
        .mount(&server)
        .await;
    let cfg = RestStreamConfig::new(&server.uri(), "/events")
        .records_path("$.data[*]")
        .replication_method(faucet_core::ReplicationMethod::Incremental)
        .replication_key("updated_at")
        .start_replication_value(json!("2024-06-01"))
        .replication_bind(ReplicationBind {
            into: faucet_core::BindTarget::Query,
            name: "updated_after".to_owned(),
            template: "gte|${bookmark}".to_owned(),
            format: faucet_core::BindFormat::Iso8601,
            advance_from: Some("$.max_updated".to_owned()),
            encode_path: true,
            path: None,
            value_type: Default::default(),
        });
    let (records, bookmark) = RestStream::new(cfg)
        .unwrap()
        .fetch_all_incremental()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(bookmark, Some(json!("2024-07-15T00:00:00Z")));
}

#[tokio::test]
async fn buffered_windowed_returns_window_end() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/w"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "updated_at": "2024-01-01T10:00:00Z" }]
        })))
        .mount(&server)
        .await;
    let window: faucet_source_rest::WindowSpec = serde_json::from_value(json!({
        "step": "1d",
        "lower": {"into": "query", "name": "start_date", "format": "date"},
        "upper": {"into": "query", "name": "end_date", "format": "date"},
    }))
    .unwrap();
    let cfg = RestStreamConfig::new(&server.uri(), "/w")
        .records_path("$.data[*]")
        .replication_method(faucet_core::ReplicationMethod::Incremental)
        .replication_key("updated_at")
        .start_replication_value(json!("2024-01-01"))
        .window(window);
    let (records, bookmark) = RestStream::new(cfg)
        .unwrap()
        .with_now_override_rfc3339("2024-01-02T00:00:00Z")
        .fetch_all_incremental()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    let bm = bookmark.expect("the window end");
    assert!(
        bm.as_str().unwrap().starts_with("2024-01-02T00:00:00"),
        "{bm}"
    );
}

/// Each request has its own matcher count, so two pages that each recover
/// after two matches both succeed within a budget of two retries.
#[tokio::test]
async fn counter_resets_after_a_non_matching_success() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |req: &Request| {
            let n = h.fetch_add(1, Ordering::SeqCst);
            let second = req.url.query_pairs().any(|(k, _)| k == "after");
            // Per page: two matched 503s then a 200.
            let attempt = if second { n - 3 } else { n };
            if attempt % 3 < 2 {
                ResponseTemplate::new(503)
            } else if second {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "id": 2 }], "next": null }))
            } else {
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "items": [{ "id": 1 }], "next": "c2" }))
            }
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::Cursor {
            next_token_path: "$.next".into(),
            param_name: "after".into(),
        })
        .max_retries(2)
        .retry_backoff(std::time::Duration::from_millis(1));
    cfg.retry_on_response = vec![rule(json!({ "status": [503] }))];
    assert_eq!(
        RestStream::new(cfg)
            .unwrap()
            .fetch_all()
            .await
            .unwrap()
            .len(),
        2
    );
}

/// With a wait source the matcher's terminal error is what the caller sees,
/// after exactly 10 retried matches, before the call layer's own budget.
#[tokio::test]
async fn matcher_terminal_error_precedes_the_call_layer_rate_limit_budget() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("GET"))
        .and(path("/items"))
        .respond_with(move |_: &Request| {
            h.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(503).insert_header("Retry-After", "0")
        })
        .mount(&server)
        .await;
    let mut cfg = RestStreamConfig::new(&server.uri(), "/items")
        .records_path("$.items[*]")
        .pagination(PaginationStyle::None)
        .max_retries(2)
        .retry_backoff(std::time::Duration::from_millis(1));
    cfg.retry_on_response = vec![rule(json!({ "status": [503] }))];
    let err = RestStream::new(cfg).unwrap().fetch_all().await.unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Source(_)),
        "{err:?}"
    );
    assert!(
        err.to_string().contains("still matched retry_on_response"),
        "{err}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 11);
}
