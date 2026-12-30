//! Integration tests for offset-into-query-variable pagination (#550) against a
//! wiremock GraphQL endpoint.
//!
//! HTTP-only (no Docker): wiremock fakes the GraphQL server and a closure-based
//! `Respond` impl reads the `q_offset` variable from each POST body to serve the
//! matching slice of records. The offset style advances an integer offset
//! variable and terminates on a *short page* (fewer than `page_size` records),
//! not on a `pageInfo` boolean.

use faucet_core::Source;
use faucet_source_graphql::config::{GraphqlOffsetPagination, OffsetPaginationKind};
use faucet_source_graphql::{GraphqlStream, GraphqlStreamConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

/// Read the `q_offset` variable from a GraphQL request body.
fn request_offset(req: &Request) -> Option<u64> {
    let body: Value = serde_json::from_slice(&req.body).expect("request body is JSON");
    body.get("variables")
        .and_then(|v| v.get("q_offset"))
        .and_then(|v| v.as_u64())
}

/// Build a page payload with `n` records under `data.orders`, ids `start..start+n`.
fn make_page(start: u64, n: u64) -> Value {
    let rows: Vec<Value> = (start..start + n).map(|i| json!({ "id": i })).collect();
    json!({ "data": { "orders": rows } })
}

/// An offset-pagination config pointing at `server`, page size 250.
fn offset_config(
    server: &MockServer,
    page_size: usize,
    stop_when_short: bool,
) -> GraphqlStreamConfig {
    GraphqlStreamConfig::new(
        server.uri(),
        "query($q_offset: Int) { orders(first: 250, offset: $q_offset) { id } }",
    )
    .records_path("$.data.orders[*]")
    .offset_pagination(GraphqlOffsetPagination {
        r#type: OffsetPaginationKind::Offset,
        offset_variable: "q_offset".into(),
        page_size,
        stop_when_short,
        substitute_in_query: false,
        rows_path: None,
        allow_repeated_pages: false,
    })
}

/// A query-language config that embeds the offset in the query STRING via
/// `${q_offset}` and pages by string substitution (#569).
fn substitute_config(server: &MockServer, page_size: usize) -> GraphqlStreamConfig {
    GraphqlStreamConfig::new(
        server.uri(),
        "{ reportQuery(query: \"FROM orders SHOW id LIMIT 250 OFFSET ${q_offset}\") \
         { tableData { rowData } } }",
    )
    .records_path("$.data.orders[*]")
    .offset_pagination(GraphqlOffsetPagination {
        r#type: OffsetPaginationKind::Offset,
        offset_variable: "q_offset".into(),
        page_size,
        stop_when_short: true,
        substitute_in_query: true,
        rows_path: None,
        allow_repeated_pages: false,
    })
}

/// Read the offset from `OFFSET <n>` inside the request's `query` string.
fn request_offset_from_query(req: &Request) -> Option<u64> {
    let body: Value = serde_json::from_slice(&req.body).expect("request body is JSON");
    let q = body.get("query")?.as_str()?;
    let after = q.split("OFFSET ").nth(1)?;
    after
        .trim_start()
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

/// Two pages: a full page (250) then a short page (100) → stop. Asserts the
/// second request carried the incremented offset (250) and that the first
/// request started at offset 0.
#[tokio::test(flavor = "multi_thread")]
async fn offset_walks_two_pages_and_stops_on_short_page() {
    let server = MockServer::start().await;
    let page_size: u64 = 250;

    // Record every offset the server saw, in order.
    let offsets = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let offsets_resp = Arc::clone(&offsets);

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            let offset = request_offset(req).expect("q_offset must be injected on every request");
            offsets_resp.lock().unwrap().push(offset);
            // page 1: offset 0 → 250 records (full). page 2: offset 250 → 100
            // records (short → stop). Anything beyond → empty.
            let n = match offset {
                0 => page_size,
                250 => 100,
                _ => 0,
            };
            ResponseTemplate::new(200).set_body_json(make_page(offset, n))
        })
        .mount(&server)
        .await;

    let source = GraphqlStream::new(offset_config(&server, page_size as usize, true));
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, page_size as usize);

    let mut sizes = Vec::new();
    let mut total = 0usize;
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
        total += page.records.len();
        assert!(
            page.bookmark.is_none(),
            "no incremental mode → bookmark None"
        );
    }

    assert_eq!(
        sizes,
        vec![250, 100],
        "one full page then the short final page"
    );
    assert_eq!(total, 350);

    // Exactly two requests, with the offset incremented by page_size.
    let seen = offsets.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![0, 250],
        "first request starts at offset 0; second carries the incremented offset"
    );
}

/// Query-string substitution mode: the offset is baked into the query
/// STRING (`OFFSET ${q_offset}`), not sent as a variable. Assert the server
/// sees the incremented offset in the query text and no `variables.q_offset`,
/// and that pagination walks two pages and stops on the short one (#569).
#[tokio::test(flavor = "multi_thread")]
async fn offset_substituted_into_query_string_pages_and_stops() {
    let server = MockServer::start().await;
    let page_size: u64 = 250;

    let offsets = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let offsets_resp = Arc::clone(&offsets);

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            // The offset must be in the query string, not a variable.
            let offset = request_offset_from_query(req)
                .expect("offset must be substituted into the query string");
            assert!(
                request_offset(req).is_none(),
                "substitute mode must not also send a q_offset variable"
            );
            offsets_resp.lock().unwrap().push(offset);
            let n = match offset {
                0 => page_size,
                250 => 100,
                _ => 0,
            };
            ResponseTemplate::new(200).set_body_json(make_page(offset, n))
        })
        .mount(&server)
        .await;

    let source = GraphqlStream::new(substitute_config(&server, page_size as usize));
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, page_size as usize);

    let mut total = 0usize;
    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
        total += page.records.len();
    }
    assert_eq!(sizes, vec![250, 100]);
    assert_eq!(total, 350);
    assert_eq!(
        offsets.lock().unwrap().clone(),
        vec![0, 250],
        "offset advances by page_size, substituted into the query string each request"
    );
}

/// A single short page (fewer than page_size) on the very first request stops
/// pagination immediately — one request, no phantom second page.
#[tokio::test(flavor = "multi_thread")]
async fn offset_single_short_page_stops_immediately() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_resp = Arc::clone(&hits);

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            hits_resp.fetch_add(1, Ordering::SeqCst);
            let offset = request_offset(req).unwrap();
            ResponseTemplate::new(200).set_body_json(make_page(offset, 10))
        })
        .mount(&server)
        .await;

    let source = GraphqlStream::new(offset_config(&server, 250, true));
    let records = source.fetch_all().await.expect("fetch_all ok");

    assert_eq!(records.len(), 10);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "a short first page must terminate after exactly one request"
    );
}

/// With `stop_when_short: false`, a non-empty short page keeps going until a
/// fully empty page terminates the loop.
#[tokio::test(flavor = "multi_thread")]
async fn offset_stop_when_short_false_paginates_until_empty() {
    let server = MockServer::start().await;
    let page_size: u64 = 250;

    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(move |req: &Request| {
            let offset = request_offset(req).unwrap();
            // offset 0 → full (250), offset 250 → short-but-nonempty (50),
            // offset 300 → empty → stop.
            let n = match offset {
                0 => page_size,
                250 => 50,
                _ => 0,
            };
            ResponseTemplate::new(200).set_body_json(make_page(offset, n))
        })
        .mount(&server)
        .await;

    let source = GraphqlStream::new(offset_config(&server, page_size as usize, false));
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, page_size as usize);

    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        sizes.push(page.expect("page ok").records.len());
    }
    assert_eq!(
        sizes,
        vec![250, 50, 0],
        "stop_when_short: false keeps paginating over the short page until an empty page"
    );
}

/// API-15: a server that caps every page at 2 rows below the configured
/// `page_size` of 3 is read in full by default, with the offset advancing by
/// the rows received (0, 2, 4, 6) and the empty page ending the walk.
#[tokio::test(flavor = "multi_thread")]
async fn a_clamped_page_size_is_read_in_full_and_advances_by_rows_received() {
    let server = MockServer::start().await;
    let offsets = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = offsets.clone();
    Mock::given(method("POST"))
        .respond_with(move |req: &Request| {
            let off = request_offset(req).expect("offset variable");
            seen.lock().unwrap().push(off);
            let n = 5u64.saturating_sub(off).min(2);
            ResponseTemplate::new(200).set_body_json(make_page(off, n))
        })
        .mount(&server)
        .await;
    let config: GraphqlStreamConfig = serde_json::from_value(json!({
        "endpoint": server.uri(),
        "query": "query($q_offset: Int) { orders(offset: $q_offset) { id } }",
        "auth": {"type": "none"},
        "records_path": "$.data.orders[*]",
        "pagination": {"type": "Offset", "offset_variable": "q_offset", "page_size": 3}
    }))
    .unwrap();
    let records = GraphqlStream::new(config).fetch_all().await.unwrap();
    let ids: Vec<u64> = records.iter().map(|r| r["id"].as_u64().unwrap()).collect();
    assert_eq!(ids, vec![0, 1, 2, 3, 4]);
    assert_eq!(*offsets.lock().unwrap(), vec![0, 2, 4, 5]);
}

/// A server that ignores the offset returns the same page forever; the
/// identical-page guard fails the run instead of ending it green with rows
/// possibly unread (R90).
#[tokio::test(flavor = "multi_thread")]
async fn an_offset_ignoring_server_fails_on_the_repeated_page() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("POST"))
        .respond_with(move |_req: &Request| {
            h.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(make_page(0, 2))
        })
        .mount(&server)
        .await;
    let err = GraphqlStream::new(offset_config(&server, 2, false))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("same records at offset 2"), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

/// The guard compares records, so per-response `extensions` (query cost,
/// request ids) cannot defeat it.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_page_with_changing_extensions_still_fails() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("POST"))
        .respond_with(move |_req: &Request| {
            let n = h.fetch_add(1, Ordering::SeqCst);
            let mut page = make_page(0, 2);
            page["extensions"] = serde_json::json!({ "cost": { "requestId": n } });
            ResponseTemplate::new(200).set_body_json(page)
        })
        .mount(&server)
        .await;
    let err = GraphqlStream::new(offset_config(&server, 2, false))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("same records at offset 2"), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

/// A server alternating between two pages (page 1, page 2, page 1, …) went
/// round a loop: the rows behind it were never read, so the run fails.
#[tokio::test(flavor = "multi_thread")]
async fn an_offset_server_alternating_pages_fails() {
    let server = MockServer::start().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    Mock::given(method("POST"))
        .respond_with(move |_req: &Request| {
            let n = h.fetch_add(1, Ordering::SeqCst) as u64;
            ResponseTemplate::new(200).set_body_json(make_page((n % 2) * 2, 2))
        })
        .mount(&server)
        .await;
    let err = GraphqlStream::new(offset_config(&server, 2, false))
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("went round a loop"), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

/// Two pages followed by an identical adjacent page and then a distinct page:
/// the repeat fails the run by default (R90) and yields nothing from the
/// repeated page.
#[tokio::test(flavor = "multi_thread")]
async fn identical_adjacent_pages_followed_by_a_distinct_page_error_by_default() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let page = match request_offset(req).unwrap() {
                0 | 2 => make_page(0, 2),
                _ => make_page(4, 1),
            };
            ResponseTemplate::new(200).set_body_json(page)
        })
        .mount(&server)
        .await;
    let source = GraphqlStream::new(offset_config(&server, 2, false));
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);
    let first = pages.next().await.unwrap().unwrap();
    assert_eq!(first.records.len(), 2);
    let err = pages.next().await.unwrap().unwrap_err().to_string();
    assert!(err.contains("Rows may be unread"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn identical_adjacent_pages_with_allow_repeated_pages_reads_all_rows() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|req: &Request| {
            let page = match request_offset(req).unwrap() {
                0 | 2 => make_page(0, 2),
                4 => make_page(4, 1),
                _ => make_page(0, 0),
            };
            ResponseTemplate::new(200).set_body_json(page)
        })
        .mount(&server)
        .await;
    let mut config = offset_config(&server, 2, true).max_pages(10);
    if let Some(faucet_source_graphql::config::GraphqlPaginationSpec::Offset(off)) =
        &mut config.pagination
    {
        off.allow_repeated_pages = true;
    }
    let records = GraphqlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 5, "the repeated page is kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_ignoring_offset_errors_not_green() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(make_page(0, 3)))
        .mount(&server)
        .await;
    let err = GraphqlStream::new(offset_config(&server, 3, false))
        .fetch_all()
        .await
        .unwrap_err();
    assert!(
        matches!(err, faucet_core::FaucetError::Source(_)),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_run_never_emits_a_bookmark_after_the_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(make_page(0, 2)))
        .mount(&server)
        .await;
    let mut config = offset_config(&server, 2, false);
    config.replication_method = faucet_core::ReplicationMethod::Incremental;
    config.replication_key = Some("id".into());
    let source = GraphqlStream::new(config);
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);
    let mut bookmarks = 0;
    let mut failed = false;
    while let Some(page) = pages.next().await {
        match page {
            Ok(p) => bookmarks += usize::from(p.bookmark.is_some()),
            Err(_) => failed = true,
        }
    }
    assert!(failed);
    assert_eq!(bookmarks, 0);
}

/// `rows_path` counts the upstream page, so a `records_path` that drops rows
/// does not shrink the offset advance (R508).
#[tokio::test(flavor = "multi_thread")]
async fn rows_path_advances_the_offset_by_the_upstream_count() {
    let server = MockServer::start().await;
    let offsets = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let seen = offsets.clone();
    Mock::given(method("POST"))
        .respond_with(move |req: &Request| {
            let offset = request_offset(req).unwrap();
            seen.lock().unwrap().push(offset);
            // Pages of 4 upstream rows, only the even ids carry `keep`.
            let n = if offset < 8 { 4 } else { 0 };
            let rows: Vec<Value> = (offset..offset + n)
                .map(|i| json!({ "id": i, "keep": i % 2 == 0 }))
                .collect();
            ResponseTemplate::new(200).set_body_json(json!({ "data": { "orders": rows } }))
        })
        .mount(&server)
        .await;
    let mut config = GraphqlStreamConfig::new(
        server.uri(),
        "query($q_offset: Int) { orders(offset: $q_offset) { id } }",
    )
    .records_path("$.data.orders[*]")
    .offset_pagination(GraphqlOffsetPagination {
        r#type: OffsetPaginationKind::Offset,
        offset_variable: "q_offset".into(),
        page_size: 4,
        stop_when_short: false,
        substitute_in_query: false,
        rows_path: Some("$.data.orders".into()),
        allow_repeated_pages: false,
    });
    config.records_path = Some("$.data.orders[?(@.keep == true)]".into());
    let records = GraphqlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 4, "only the kept rows are emitted");
    assert_eq!(*offsets.lock().unwrap(), vec![0, 4, 8]);
}

/// An all-filtered page does not stop pagination when `rows_path` sees the
/// upstream rows.
#[tokio::test(flavor = "multi_thread")]
async fn all_filtered_page_does_not_stop_pagination_with_rows_path() {
    let server = MockServer::start().await;
    let offsets = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let seen = offsets.clone();
    Mock::given(method("POST"))
        .respond_with(move |req: &Request| {
            let offset = request_offset(req).unwrap();
            seen.lock().unwrap().push(offset);
            let rows: Vec<Value> = if offset < 4 {
                (offset..offset + 2)
                    .map(|i| json!({ "id": i, "node": null }))
                    .collect()
            } else if offset == 4 {
                vec![json!({ "id": 4, "node": { "v": 1 } })]
            } else {
                Vec::new()
            };
            ResponseTemplate::new(200).set_body_json(json!({ "data": { "orders": rows } }))
        })
        .mount(&server)
        .await;
    let config = GraphqlStreamConfig::new(
        server.uri(),
        "query($q_offset: Int) { orders(offset: $q_offset) { id } }",
    )
    .records_path("$.data.orders[*].node")
    .offset_pagination(GraphqlOffsetPagination {
        r#type: OffsetPaginationKind::Offset,
        offset_variable: "q_offset".into(),
        page_size: 2,
        stop_when_short: false,
        substitute_in_query: false,
        rows_path: Some("$.data.orders".into()),
        allow_repeated_pages: false,
    });
    let records = GraphqlStream::new(config).fetch_all().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(*offsets.lock().unwrap(), vec![0, 2, 4, 5]);
}

#[tokio::test(flavor = "multi_thread")]
async fn filter_slice_and_union_records_paths_without_rows_path_are_refused_at_load() {
    for path in [
        "$.data.orders[?(@.x)]",
        "$.data.orders[:10]",
        "$.data.orders[0,1]",
        "$.data.orders['a','b']",
    ] {
        let mut config = GraphqlStreamConfig::new("http://localhost/graphql", "{ x }")
            .records_path(path)
            .offset_pagination(GraphqlOffsetPagination {
                r#type: OffsetPaginationKind::Offset,
                offset_variable: "o".into(),
                page_size: 2,
                stop_when_short: false,
                substitute_in_query: false,
                rows_path: None,
                allow_repeated_pages: false,
            });
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("rows_path"), "{path}: {err}");
        if let Some(faucet_source_graphql::config::GraphqlPaginationSpec::Offset(off)) =
            &mut config.pagination
        {
            off.rows_path = Some("$.data.orders".into());
        }
        config.validate().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn recursive_descent_wildcard_and_edges_node_records_paths_still_load() {
    for path in [
        "$..nodes",
        "$.data.items[*]",
        "$.data.users.edges[*].node",
        "$.data['a:b'].items",
        "$.data['a,b'].items",
    ] {
        GraphqlStreamConfig::new("http://localhost/graphql", "{ x }")
            .records_path(path)
            .offset_pagination(GraphqlOffsetPagination {
                r#type: OffsetPaginationKind::Offset,
                offset_variable: "o".into(),
                page_size: 2,
                stop_when_short: false,
                substitute_in_query: false,
                rows_path: None,
                allow_repeated_pages: false,
            })
            .validate()
            .unwrap_or_else(|e| panic!("{path}: {e}"));
    }
}

#[test]
fn allow_repeated_pages_requires_max_pages() {
    let config = GraphqlStreamConfig::new("http://localhost/graphql", "{ x }").offset_pagination(
        GraphqlOffsetPagination {
            r#type: OffsetPaginationKind::Offset,
            offset_variable: "o".into(),
            page_size: 2,
            stop_when_short: false,
            substitute_in_query: false,
            rows_path: None,
            allow_repeated_pages: true,
        },
    );
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("max_pages")
    );
}

/// A page whose parent collection holds rows but whose `records_path` extracts
/// none, with no `rows_path`, fails the pass instead of ending green (R508).
#[tokio::test(flavor = "multi_thread")]
async fn lossy_extraction_fails_when_rows_path_is_unset() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "data": { "orders": [ { "id": 1, "node": null } ] } })),
        )
        .mount(&server)
        .await;
    let config =
        GraphqlStreamConfig::new(server.uri(), "query($o: Int) { orders(offset: $o) { id } }")
            .records_path("$.data.orders[*].node")
            .offset_pagination(GraphqlOffsetPagination {
                r#type: OffsetPaginationKind::Offset,
                offset_variable: "o".into(),
                page_size: 1,
                stop_when_short: false,
                substitute_in_query: false,
                rows_path: None,
                allow_repeated_pages: false,
            });
    let err = GraphqlStream::new(config)
        .fetch_all()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("extracted 0 records") && err.contains("rows_path"),
        "{err}"
    );
}

/// An empty parent collection is the normal end of data.
#[tokio::test(flavor = "multi_thread")]
async fn empty_parent_collection_still_ends_cleanly() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "data": { "orders": [] } })))
        .mount(&server)
        .await;
    let config =
        GraphqlStreamConfig::new(server.uri(), "query($o: Int) { orders(offset: $o) { id } }")
            .records_path("$.data.orders[*].node")
            .offset_pagination(GraphqlOffsetPagination {
                r#type: OffsetPaginationKind::Offset,
                offset_variable: "o".into(),
                page_size: 1,
                stop_when_short: false,
                substitute_in_query: false,
                rows_path: None,
                allow_repeated_pages: false,
            });
    assert!(
        GraphqlStream::new(config)
            .fetch_all()
            .await
            .unwrap()
            .is_empty()
    );
}
