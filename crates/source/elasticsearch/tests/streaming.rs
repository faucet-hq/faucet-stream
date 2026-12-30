//! Integration tests for `ElasticsearchSource::stream_pages` against a
//! wiremock fake of the Elasticsearch scroll API.
//!
//! Using wiremock (instead of testcontainers + real ES) keeps these tests
//! fast, deterministic, and CI-friendly: we can control exact scroll-page
//! contents, terminate the scroll on the page count of our choice, and
//! inject per-request delays for the buffered-vs-streaming timing check.

use faucet_core::{DEFAULT_BATCH_SIZE, Source};
use faucet_source_elasticsearch::{ElasticsearchSource, ElasticsearchSourceConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// One scroll page in the fake. Each page returns its slice of docs and an
/// (optional) follow-up `_scroll_id`. The final page returns an empty hits
/// array — ES's end-of-scroll sentinel.
#[derive(Clone)]
struct ScrollPage {
    docs: Vec<Value>,
}

/// Responder that walks through a fixed list of pages, returning a fresh
/// scroll-id for the initial request and re-using it for follow-ups so that
/// every later page returns one more slice until the responder is drained.
///
/// After every page is served, one more call returns an empty hits array
/// (the standard end-of-scroll). This mirrors how a real ES cluster signals
/// the scroll has been exhausted.
///
/// Wrapped in its own `PagedResponder` struct (not just an `Arc<Inner>`) so
/// the orphan rule lets us implement wiremock's `Respond` trait. The
/// `Arc<Inner>` lives behind it so the same shared cursor is used by both
/// the `_search` and `_search/scroll` mocks.
#[derive(Clone)]
struct PagedResponder {
    inner: Arc<PagedInner>,
}

struct PagedInner {
    pages: Vec<ScrollPage>,
    cursor: AtomicUsize,
    per_request_delay: Option<Duration>,
}

impl PagedResponder {
    fn new(pages: Vec<ScrollPage>) -> Self {
        Self {
            inner: Arc::new(PagedInner {
                pages,
                cursor: AtomicUsize::new(0),
                per_request_delay: None,
            }),
        }
    }

    fn with_delay(pages: Vec<ScrollPage>, per_request_delay: Duration) -> Self {
        Self {
            inner: Arc::new(PagedInner {
                pages,
                cursor: AtomicUsize::new(0),
                per_request_delay: Some(per_request_delay),
            }),
        }
    }
}

impl Respond for PagedResponder {
    fn respond(&self, _req: &Request) -> ResponseTemplate {
        let idx = self.inner.cursor.fetch_add(1, Ordering::SeqCst);
        let body = if idx < self.inner.pages.len() {
            // Return docs for this page wrapped in ES's hit envelope.
            let hits: Vec<Value> = self.inner.pages[idx]
                .docs
                .iter()
                .enumerate()
                .map(|(i, doc)| {
                    json!({
                        "_index": "test",
                        "_id": format!("{idx}-{i}"),
                        "_source": doc,
                    })
                })
                .collect();
            json!({
                "_scroll_id": format!("scroll-{}", idx + 1),
                "hits": {
                    // The search's total covers the whole result, not this page.
                    "total": {
                        "value": self.inner.pages.iter().map(|p| p.docs.len()).sum::<usize>(),
                        "relation": "eq"
                    },
                    "hits": hits,
                }
            })
        } else {
            // End-of-scroll: empty hits, still a scroll_id (some ES versions
            // keep returning one until DELETE).
            json!({
                "_scroll_id": "scroll-final",
                "hits": {
                    "total": {"value": 0, "relation": "eq"},
                    "hits": []
                }
            })
        };

        let mut tmpl = ResponseTemplate::new(200).set_body_json(body);
        if let Some(d) = self.inner.per_request_delay {
            tmpl = tmpl.set_delay(d);
        }
        tmpl
    }
}

/// Mount the initial `_search` and the follow-up `_search/scroll` handlers
/// against a single shared `PagedResponder` so every call advances the
/// cursor. Also mounts a no-op DELETE so scroll cleanup does not 404.
async fn mount_paged_responder(server: &MockServer, responder: PagedResponder) {
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .respond_with(responder.clone())
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_search/scroll"))
        .respond_with(responder)
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(server)
        .await;
}

/// Build documents `{"id": start..start+n}` for fixtures.
fn make_docs(start: usize, n: usize) -> Vec<Value> {
    (start..start + n).map(|i| json!({"id": i})).collect()
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_chunks_via_scroll() {
    // 10 pages of 1000 docs each = 10_000 docs total.
    let server = MockServer::start().await;
    let pages: Vec<ScrollPage> = (0..10)
        .map(|i| ScrollPage {
            docs: make_docs(i * 1000, 1000),
        })
        .collect();
    mount_paged_responder(&server, PagedResponder::new(pages)).await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(1000);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);

    let mut page_count = 0;
    let mut total = 0;
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        page_count += 1;
        total += page.records.len();
        assert_eq!(
            page.records.len(),
            1000,
            "every page must be exactly batch_size docs when total is a multiple"
        );
        assert!(
            page.bookmark.is_none(),
            "elasticsearch source has no incremental mode yet; bookmark must be None"
        );
    }
    assert_eq!(page_count, 10, "10 scroll pages → 10 emitted StreamPages");
    assert_eq!(total, 10_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_partial_final_page() {
    // 3 pages: 1000, 1000, 500.
    let server = MockServer::start().await;
    let pages = vec![
        ScrollPage {
            docs: make_docs(0, 1000),
        },
        ScrollPage {
            docs: make_docs(1000, 1000),
        },
        ScrollPage {
            docs: make_docs(2000, 500),
        },
    ];
    mount_paged_responder(&server, PagedResponder::new(pages)).await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(1000);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 1000);

    let mut sizes = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        sizes.push(page.records.len());
    }
    assert_eq!(
        sizes,
        vec![1000, 1000, 500],
        "partial trailing scroll page must hold the remainder"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_batch_size_zero_drains_the_scroll_into_one_page() {
    // batch_size = 0 drains every scroll page into ONE emitted page. It used
    // to issue a single capped `_search` (size 10 000) and silently drop every
    // hit beyond it (#789 MSG-90), which the old version of this test pinned.
    let server = MockServer::start().await;
    mount_paged_responder(
        &server,
        PagedResponder::new(vec![
            ScrollPage {
                docs: make_docs(0, 1234),
            },
            ScrollPage {
                docs: make_docs(1234, 766),
            },
        ]),
    )
    .await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(0);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 0);

    let mut collected = Vec::new();
    while let Some(page) = pages.next().await {
        collected.push(page.expect("page ok").records.len());
    }
    assert_eq!(
        collected,
        vec![2000],
        "batch_size = 0 must emit exactly one page covering all docs"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn fetch_all_with_batch_size_zero_returns_all_records() {
    // Regression for #78/#33: the batch (`fetch_all`) path used to interpolate
    // `size={batch_size}` → `size=0`, which makes Elasticsearch return zero
    // hits. The initial search must instead use the large no-batching page
    // size. The search matcher *requires* `size=10000`, so before the fix the
    // request (size=0) would not match and `fetch_all` would error/return
    // nothing.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .and(query_param("size", "10000"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_scroll_id": "scroll-1",
            "hits": {
                "total": {"value": 3, "relation": "eq"},
                "hits": make_docs(0, 3)
                    .into_iter()
                    .enumerate()
                    .map(|(i, doc)| json!({"_index": "test", "_id": format!("{i}"), "_source": doc}))
                    .collect::<Vec<_>>(),
            }
        })))
        .mount(&server)
        .await;
    // Scroll continuation returns empty to terminate the loop.
    Mock::given(method("POST"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_scroll_id": "scroll-1",
            "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(&server)
        .await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(0);
    let source = ElasticsearchSource::new(config).unwrap();
    let records = source.fetch_all().await.unwrap();
    assert_eq!(records.len(), 3, "batch_size=0 must not send size=0");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_empty_result_yields_no_pages() {
    let server = MockServer::start().await;
    // Initial search returns zero hits — scroll is over before it begins.
    mount_paged_responder(&server, PagedResponder::new(vec![])).await;

    let config =
        ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(DEFAULT_BATCH_SIZE);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, DEFAULT_BATCH_SIZE);

    // The first scroll response has empty hits, which the impl yields as
    // page 1 (initial response is always emitted), then terminates. The
    // emitted page has zero records and no bookmark.
    let first = pages
        .next()
        .await
        .expect("initial response is always emitted")
        .expect("page ok");
    assert!(first.records.is_empty());
    assert!(first.bookmark.is_none());
    assert!(pages.next().await.is_none(), "no further pages");
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_preserves_doc_contents() {
    let server = MockServer::start().await;
    let pages = vec![ScrollPage {
        docs: vec![
            json!({"id": 1, "name": "alpha"}),
            json!({"id": 2, "name": "beta"}),
            json!({"id": 3, "name": "gamma"}),
        ],
    }];
    mount_paged_responder(&server, PagedResponder::new(pages)).await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(2);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 2);

    let mut all = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.expect("page ok");
        all.extend(page.records);
    }
    assert_eq!(all.len(), 3);
    assert_eq!(all[0]["id"], 1);
    assert_eq!(all[0]["name"], "alpha");
    assert_eq!(all[2]["name"], "gamma");
}

/// Catches the "buffered-then-chunked" anti-pattern by injecting a fixed
/// delay on every mocked HTTP response.
///
/// The default `Source::stream_pages` impl calls `fetch_with_context` which
/// drives the full scroll loop *before* any page is yielded — so the
/// consumer sees the first page only after every scroll round-trip has
/// completed. The streaming impl yields each scroll response as soon as it
/// lands.
///
/// With N pages each costing `delay`, the buffered impl takes ≥ N×delay to
/// produce the first page; the streaming impl takes ≈ delay. We assert
/// `first_elapsed < (N-1) × delay / 2`, which fails for the buffered impl
/// but passes for the streaming one with comfortable margin.
#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_first_page_arrives_before_full_scroll_completes() {
    let server = MockServer::start().await;
    // 5 pages of 100 docs, each with 100ms delay → ~500ms to fully drain,
    // ~100ms to get the first page.
    let pages: Vec<ScrollPage> = (0..5)
        .map(|i| ScrollPage {
            docs: make_docs(i * 100, 100),
        })
        .collect();
    let responder = PagedResponder::with_delay(pages, Duration::from_millis(100));
    mount_paged_responder(&server, responder).await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test").with_batch_size(100);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let start = Instant::now();
    let mut pages = source.stream_pages(&ctx, 100);

    let first_page = pages
        .next()
        .await
        .expect("first page exists")
        .expect("page ok");
    let first_elapsed = start.elapsed();
    assert_eq!(first_page.records.len(), 100);

    // Buffered impl would take ≥ 5 × 100ms = 500ms to deliver page 1; the
    // streaming impl should deliver it after a single round-trip (~100ms).
    // 250ms gives ample margin for scheduling jitter while still failing
    // the buffered impl.
    assert!(
        first_elapsed < Duration::from_millis(250),
        "first page should arrive after the first scroll request only; \
         took {first_elapsed:?}",
    );

    // Drain the rest so wiremock cleanup doesn't fight an in-flight request.
    while let Some(page) = pages.next().await {
        let _ = page.expect("page ok");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_respects_max_pages_cap() {
    let server = MockServer::start().await;
    let pages: Vec<ScrollPage> = (0..5)
        .map(|i| ScrollPage {
            docs: make_docs(i * 100, 100),
        })
        .collect();
    mount_paged_responder(&server, PagedResponder::new(pages)).await;

    let config = ElasticsearchSourceConfig::new(server.uri(), "test")
        .with_batch_size(100)
        .max_pages(3);
    let source = ElasticsearchSource::new(config).unwrap();

    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 100);

    let mut count = 0;
    while let Some(page) = pages.next().await {
        let _ = page.expect("page ok");
        count += 1;
    }
    assert_eq!(count, 3, "max_pages=3 caps emitted pages at 3");
}

/// A parent value substituted into the index is percent-encoded, so it stays
/// one path segment (#789 MSG-94).
#[tokio::test(flavor = "multi_thread")]
async fn substituted_index_values_are_path_encoded() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/logs-a%2Fb%3Fx/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "hits": {"total": {"value": 1, "relation": "eq"}, "hits": [{"_source": {"ok": true}}]}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "logs-{p.t}"))
            .unwrap();
    let ctx: HashMap<String, Value> = [("p.t".to_string(), json!("a/b?x"))].into();
    let records = source.fetch_with_context(&ctx).await.unwrap();
    assert_eq!(records, vec![json!({"ok": true})]);
}

/// A hung cluster fails the request after `request_timeout_secs` (MSG-58).
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_search_times_out() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
        .mount(&server)
        .await;
    let mut config = ElasticsearchSourceConfig::new(server.uri(), "test");
    config.request_timeout_secs = 1;
    let source = ElasticsearchSource::new(config).unwrap();
    let started = std::time::Instant::now();
    assert!(source.fetch_all().await.is_err());
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_pages_counts_scroll_calls_on_the_installed_recorder() {
    let server = MockServer::start().await;
    mount_paged_responder(
        &server,
        PagedResponder::new(vec![ScrollPage {
            docs: make_docs(0, 3),
        }]),
    )
    .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "test")).unwrap();
    faucet_conformance::calls::assert_source_records_roundtrips(&source).await;
}

/// A scroll page whose hits carry no `_source` (an index mapped with
/// `_source.enabled: false`) fails the read instead of ending the scroll
/// early with the documents silently dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_of_hits_without_source_fails_the_read() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_scroll_id": "s1",
            "hits": {"hits": [{"_index": "test", "_id": "a", "_source": {"id": 1}}]}
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_scroll_id": "s1",
            "hits": {"hits": [{"_index": "nosrc", "_id": "b"}, {"_index": "nosrc", "_id": "c"}]}
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(&server)
        .await;

    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "test")).unwrap();
    let err = source.fetch_all().await.unwrap_err().to_string();
    assert!(err.contains("nosrc/b") && err.contains("_source"), "{err}");
}

/// A search response with no `hits` envelope reads as an empty result.
#[tokio::test(flavor = "multi_thread")]
async fn a_response_without_hits_reads_as_empty() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"took": 1})))
        .mount(&server)
        .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "test")).unwrap();
    assert!(source.fetch_all().await.unwrap().is_empty());
}

/// Mount a search returning `first` and a scroll returning `scroll`.
async fn search_then_scroll(first: Value, scroll: Value) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/test/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(first))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(scroll))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(&server)
        .await;
    server
}

async fn read_err(server: &MockServer) -> String {
    ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "test"))
        .unwrap()
        .fetch_all()
        .await
        .unwrap_err()
        .to_string()
}

fn hit(id: u64) -> Value {
    json!({"_index": "test", "_id": id.to_string(), "_source": {"id": id}})
}

/// A search or scroll page the cluster reports as incomplete (failed shards,
/// a timed-out search) fails the read instead of ending it with documents
/// missing; skipped shards are not a failure.
#[tokio::test(flavor = "multi_thread")]
async fn an_incomplete_search_or_scroll_fails_the_read() {
    let failed = json!({"total": 2, "failed": 1, "failures": [
        {"index": "test", "reason": {"type": "node_disconnected_exception", "reason": "node left"}}
    ]});
    let server = search_then_scroll(
        json!({"_scroll_id": "s1", "_shards": failed, "hits": {"hits": [hit(1)]}}),
        json!({"_scroll_id": "s1", "hits": {"hits": []}}),
    )
    .await;
    let err = read_err(&server).await;
    assert!(
        err.contains("1 of 2 shard(s) failed (node_disconnected_exception on test: node left)"),
        "{err}"
    );

    let server = search_then_scroll(
        json!({"_scroll_id": "s1", "hits": {"hits": [hit(1)]}}),
        json!({"_scroll_id": "s1", "_shards": failed, "hits": {"hits": [hit(2)]}}),
    )
    .await;
    assert!(read_err(&server).await.contains("shard(s) failed"));

    let server = search_then_scroll(
        json!({"_scroll_id": "s1", "timed_out": true, "hits": {"hits": [hit(1)]}}),
        json!({"_scroll_id": "s1", "hits": {"hits": []}}),
    )
    .await;
    assert!(read_err(&server).await.contains("timed out"));

    let server = search_then_scroll(
        json!({"_scroll_id": "s1", "_shards": {"total": 5, "failed": 0, "skipped": 2},
               "hits": {"hits": [hit(1)]}}),
        json!({"_scroll_id": "s1", "hits": {"hits": []}}),
    )
    .await;
    let records = ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "test"))
        .unwrap()
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}

/// The initial search asks for index (`_doc`) order, the order the scroll API
/// reads fastest; the scroll follow-ups carry no sort of their own.
#[tokio::test]
async fn the_initial_search_sorts_by_doc_order() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/idx/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "hits": {"total": {"value": 1, "relation": "eq"}, "hits": [{"_source": {"id": 1}}]}
        })))
        .mount(&server)
        .await;
    let config =
        ElasticsearchSourceConfig::new(server.uri(), "idx").query(json!({"term": {"kind": "a"}}));
    let source = ElasticsearchSource::new(config).unwrap();
    let rows = source.fetch_all().await.unwrap();
    assert_eq!(rows, vec![json!({"id": 1})]);

    let requests = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        body,
        json!({"query": {"term": {"kind": "a"}}, "sort": ["_doc"], "track_total_hits": true})
    );
}

fn search_reply(scroll_id: Option<&str>, total: Value, docs: usize) -> Value {
    let mut body = json!({
        "hits": {
            "total": total,
            "hits": (0..docs).map(|i| json!({"_index": "t", "_id": i, "_source": {"i": i}})).collect::<Vec<_>>(),
        }
    });
    if let Some(id) = scroll_id {
        body["_scroll_id"] = json!(id);
    }
    body
}

async fn search_only(server: &MockServer, reply: Value) {
    Mock::given(method("POST"))
        .and(path("/idx/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(reply))
        .mount(server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(server)
        .await;
}

/// R80: a response with hits but no `_scroll_id` is only the whole result when
/// the exact total says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_without_a_scroll_id_is_complete_only_when_it_reaches_the_total() {
    let server = MockServer::start().await;
    search_only(
        &server,
        search_reply(None, json!({"value": 5, "relation": "eq"}), 3),
    )
    .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "idx")).unwrap();
    let e = source.fetch_all().await.unwrap_err().to_string();
    assert!(e.contains("3 hit(s)") && e.contains("5 document(s)"), "{e}");

    let server = MockServer::start().await;
    search_only(
        &server,
        search_reply(None, json!({"value": 3, "relation": "eq"}), 3),
    )
    .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "idx")).unwrap();
    assert_eq!(source.fetch_all().await.unwrap().len(), 3);

    // A valid empty result ends cleanly.
    let server = MockServer::start().await;
    search_only(
        &server,
        search_reply(None, json!({"value": 0, "relation": "eq"}), 0),
    )
    .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "idx")).unwrap();
    assert!(source.fetch_all().await.unwrap().is_empty());
}

/// R80: a scroll that ends short of the exact total fails; a `gte` total is a
/// lower bound and is not reconciled.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_scroll_is_reconciled_with_the_exact_total() {
    for (relation, ok) in [("eq", false), ("gte", true)] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/idx/_search"))
            .respond_with(ResponseTemplate::new(200).set_body_json(search_reply(
                Some("s1"),
                json!({"value": 4, "relation": relation}),
                2,
            )))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/_search/scroll"))
            .respond_with(ResponseTemplate::new(200).set_body_json(search_reply(
                Some("s1"),
                json!(4),
                0,
            )))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/_search/scroll"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
            .mount(&server)
            .await;
        let source =
            ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "idx")).unwrap();
        let got = source.fetch_all().await;
        assert_eq!(got.is_ok(), ok, "{relation}: {got:?}");
        if !ok {
            let e = got.unwrap_err().to_string();
            assert!(
                e.contains("ended after 2") && e.contains("counted 4"),
                "{e}"
            );
        }
    }
}

/// R322: a rejected scroll page still leaves the guard holding the newest
/// scroll id, so the context that page rotated to is the one cleared.
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_page_still_clears_the_newest_scroll_id() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/idx/_search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(search_reply(
            Some("s1"),
            json!({"value": 4, "relation": "eq"}),
            2,
        )))
        .mount(&server)
        .await;
    let mut rejected = search_reply(Some("s2"), json!(4), 0);
    rejected["timed_out"] = json!(true);
    Mock::given(method("POST"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(rejected))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/_search/scroll"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"succeeded": true})))
        .mount(&server)
        .await;
    let source =
        ElasticsearchSource::new(ElasticsearchSourceConfig::new(server.uri(), "idx")).unwrap();
    assert!(source.fetch_all().await.is_err());
    // The clear-scroll is a detached task.
    for _ in 0..50 {
        let deletes: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.method.as_str() == "DELETE")
            .collect();
        if let Some(d) = deletes.first() {
            let body: Value = serde_json::from_slice(&d.body).unwrap();
            assert_eq!(body["scroll_id"], json!("s2"));
            return;
        }
        #[allow(clippy::disallowed_methods)] // polls for a detached cleanup task
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the scroll context was never cleared");
}
