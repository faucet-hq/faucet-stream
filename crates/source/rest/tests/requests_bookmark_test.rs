//! An incremental REST source with several `requests:` entries keeps one
//! bookmark per entry, so an entry with its own sequence never resumes from
//! another entry's position. Stored state is versioned (schema 1); a bookmark
//! from an earlier release is the start every entry resumes from.

use faucet_core::state_version::resolve_for_source;
use faucet_core::{ReplicationMethod, Source};
use faucet_source_rest::{PaginationStyle, RestStream, RestStreamConfig};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::HashMap;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const EU: &str = "e77abed24194121d";
const US: &str = "96366955c414205b";

fn since_bind() -> faucet_core::ReplicationBind {
    serde_json::from_value(json!({"into": "query", "name": "since"})).unwrap()
}

/// `/items/eu` serves ids up to 100, `/items/us` up to 50; with a `since`
/// bound each entry serves only what lies above it.
async fn two_entry_feed() -> MockServer {
    let server = MockServer::start().await;
    for (region, max) in [("eu", 100), ("us", 50)] {
        for (since, rows) in [
            (Some("100"), json!([])),
            (Some("50"), json!([])),
            (Some("75"), json!([])),
            (None, json!([{"id": max - 1}, {"id": max}])),
        ] {
            let mut mock = Mock::given(method("GET")).and(path(format!("/items/{region}")));
            mock = match since {
                Some(s) => mock.and(query_param("since", s)),
                None => mock,
            };
            mock.respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": rows})))
                .with_priority(if since.is_some() { 1 } else { 5 })
                .mount(&server)
                .await;
        }
    }
    server
}

fn two_entries(server: &MockServer) -> RestStreamConfig {
    RestStreamConfig::new(&server.uri(), "/items/{region}")
        .records_path("$.data[*]")
        .pagination(PaginationStyle::None)
        .replication_method(ReplicationMethod::Incremental)
        .replication_key("id")
        .replication_bind(since_bind())
        .add_partition(HashMap::from([("region".to_string(), json!("eu"))]))
        .add_partition(HashMap::from([("region".to_string(), json!("us"))]))
}

async fn drain(stream: &RestStream) -> (usize, Option<Value>) {
    let ctx: HashMap<String, Value> = HashMap::new();
    let mut pages = Source::stream_pages(stream, &ctx, 1000);
    let (mut records, mut bookmark) = (0, None);
    while let Some(page) = pages.next().await {
        let page = page.unwrap();
        records += page.records.len();
        if page.bookmark.is_some() {
            assert!(bookmark.is_none(), "one bookmark, after every entry");
            bookmark = page.bookmark;
        }
    }
    (records, bookmark)
}

async fn since_of(server: &MockServer, region: &str) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path() == format!("/items/{region}"))
        .map(|r| {
            r.url
                .query_pairs()
                .find(|(k, _)| k == "since")
                .map(|(_, v)| v.into_owned())
                .unwrap_or_default()
        })
        .collect()
}

#[tokio::test]
async fn each_entry_keeps_and_resumes_from_its_own_bookmark() {
    let server = two_entry_feed().await;
    let (records, bookmark) = drain(&RestStream::new(two_entries(&server)).unwrap()).await;
    assert_eq!(records, 4);
    assert_eq!(bookmark, Some(json!({"requests": {EU: 100, US: 50}})));

    let next = RestStream::new(two_entries(&server)).unwrap();
    next.apply_start_bookmark(bookmark.unwrap()).await.unwrap();
    let (records, _) = drain(&next).await;
    assert_eq!(records, 0);
    assert_eq!(since_of(&server, "eu").await.last().unwrap(), "100");
    assert_eq!(since_of(&server, "us").await.last().unwrap(), "50");
}

#[tokio::test]
async fn a_bookmark_from_an_earlier_release_is_every_entry_s_start() {
    let server = two_entry_feed().await;
    let stored: Value =
        serde_json::from_str(include_str!("fixtures/requests-bookmark-legacy-v0.json")).unwrap();
    let source = RestStream::new(two_entries(&server)).unwrap();
    assert_eq!(source.state_schema(), 1);
    let resolved = resolve_for_source("k", &stored, &source).unwrap();
    assert_eq!(resolved.migrated_from, Some(0));
    source.apply_start_bookmark(resolved.data).await.unwrap();
    let (_, bookmark) = drain(&source).await;
    assert_eq!(since_of(&server, "eu").await, vec!["75"]);
    assert_eq!(since_of(&server, "us").await, vec!["75"]);
    assert_eq!(bookmark, Some(json!({"requests": {EU: 75, US: 75}})));

    let bare = RestStream::new(two_entries(&server)).unwrap();
    let resolved = resolve_for_source("k", &json!(75), &bare).unwrap();
    assert_eq!(resolved.data, json!(75));
}

#[tokio::test]
async fn the_frozen_per_entry_bookmark_resumes() {
    let server = two_entry_feed().await;
    let stored: Value =
        serde_json::from_str(include_str!("fixtures/requests-bookmark-v1.json")).unwrap();
    let source = RestStream::new(two_entries(&server)).unwrap();
    let resolved = resolve_for_source("k", &stored, &source).unwrap();
    assert_eq!(resolved.migrated_from, None);
    source.apply_start_bookmark(resolved.data).await.unwrap();
    drain(&source).await;
    assert_eq!(since_of(&server, "eu").await, vec!["100"]);
    assert_eq!(since_of(&server, "us").await, vec!["50"]);
}

#[tokio::test]
async fn an_entry_removed_from_the_config_drops_out_of_the_bookmark() {
    let server = two_entry_feed().await;
    let source = RestStream::new(two_entries(&server)).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {EU: 100, US: 50, "0000000000000000": 7}}))
        .await
        .unwrap();
    let (_, bookmark) = drain(&source).await;
    assert_eq!(bookmark, Some(json!({"requests": {EU: 100, US: 50}})));
}

fn one_entry(server: &MockServer, region: &str) -> RestStreamConfig {
    RestStreamConfig::new(&server.uri(), "/items/{region}")
        .records_path("$.data[*]")
        .pagination(PaginationStyle::None)
        .replication_method(ReplicationMethod::Incremental)
        .replication_key("id")
        .replication_bind(since_bind())
        .add_partition(HashMap::from([("region".to_string(), json!(region))]))
}

/// A single entry resumes from its position and stores the per-entry form with
/// the one-entry marker (#1168 R285; it used to store a plain scalar).
#[tokio::test]
async fn a_single_entry_resumes_from_its_position_and_stores_the_per_entry_form() {
    let server = two_entry_feed().await;
    let source = RestStream::new(one_entry(&server, "us")).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {EU: 100, US: 50}}))
        .await
        .unwrap();
    let (_, bookmark) = drain(&source).await;
    assert_eq!(since_of(&server, "us").await, vec!["50"]);
    assert_eq!(bookmark, Some(json!({"requests": {US: 50, "~": 50}})));
}

#[tokio::test]
async fn one_request_persists_the_per_entry_form() {
    let server = two_entry_feed().await;
    let (_, bookmark) = drain(&RestStream::new(one_entry(&server, "us")).unwrap()).await;
    assert_eq!(bookmark, Some(json!({"requests": {US: 50, "~": 50}})));
}

/// The finding's repro: adding a second entry after a one-entry run must not
/// hand the first entry's position to the new one.
#[tokio::test]
async fn adding_a_second_request_does_not_inherit_the_first_bookmark() {
    let server = two_entry_feed().await;
    let source = RestStream::new(two_entries(&server)).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {US: 50, "~": 50}}))
        .await
        .unwrap();
    drain(&source).await;
    assert_eq!(since_of(&server, "us").await, vec!["50"]);
    assert_eq!(
        since_of(&server, "eu").await,
        vec![""],
        "the new entry starts fresh, never from the other entry's marker"
    );
}

/// Editing the lone entry changes its id; the marker keeps its position.
#[tokio::test]
async fn editing_the_lone_entry_uses_tilde_and_warns() {
    let server = two_entry_feed().await;
    let source = RestStream::new(one_entry(&server, "eu")).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {US: 50, "~": 50}}))
        .await
        .unwrap();
    drain(&source).await;
    assert_eq!(since_of(&server, "eu").await, vec!["50"]);
}

/// A map left by a multi-entry run carries no marker, so a lone survivor
/// starts fresh rather than adopt a position that was another entry's.
#[tokio::test]
async fn multi_entry_map_with_one_key_does_not_seed_a_lone_survivor() {
    let server = two_entry_feed().await;
    let source = RestStream::new(one_entry(&server, "eu")).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {US: 50}}))
        .await
        .unwrap();
    drain(&source).await;
    assert_eq!(since_of(&server, "eu").await, vec![""]);
}

#[tokio::test]
async fn multi_entry_reads_ignore_tilde() {
    let server = two_entry_feed().await;
    let source = RestStream::new(two_entries(&server)).unwrap();
    source
        .apply_start_bookmark(json!({"requests": {EU: 100, US: 50, "~": 7}}))
        .await
        .unwrap();
    let (_, bookmark) = drain(&source).await;
    assert_eq!(since_of(&server, "eu").await, vec!["100"]);
    assert_eq!(since_of(&server, "us").await, vec!["50"]);
    assert_eq!(bookmark, Some(json!({"requests": {EU: 100, US: 50}})));
}

/// A zero-row run converts a plain bookmark of an earlier release to the
/// per-entry form.
#[tokio::test]
async fn zero_row_run_carries_a_matched_stored_value_forward() {
    let server = two_entry_feed().await;
    let source = RestStream::new(one_entry(&server, "us")).unwrap();
    source.apply_start_bookmark(json!(50)).await.unwrap();
    let (records, bookmark) = drain(&source).await;
    assert_eq!(records, 0);
    assert_eq!(bookmark, Some(json!({"requests": {US: 50, "~": 50}})));
}

/// A fresh one-entry source whose first run is empty keeps the start value it
/// was configured with, as the page stream always did (it used to store the
/// plain scalar), now in the per-entry form. Nothing else is invented.
#[tokio::test]
async fn zero_row_first_run_keeps_only_the_configured_start_in_per_entry_form() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/items/us"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": []})))
        .mount(&server)
        .await;
    let mut cfg = one_entry(&server, "us");
    cfg.start_replication_value = Some(json!(10));
    let (records, bookmark) = drain(&RestStream::new(cfg).unwrap()).await;
    assert_eq!(records, 0);
    assert_eq!(bookmark, Some(json!({"requests": {US: 10, "~": 10}})));
}

/// The frozen single-entry shape parses and resumes.
#[tokio::test]
async fn per_entry_form_round_trips_through_migrate_state() {
    let server = two_entry_feed().await;
    let stored: Value = serde_json::from_str(include_str!(
        "../../../conformance/tests/fixtures/state/rest-requests-single-entry-v1.json"
    ))
    .unwrap();
    let source = RestStream::new(one_entry(&server, "us")).unwrap();
    let resolved = resolve_for_source("k", &stored, &source).unwrap();
    assert_eq!(resolved.migrated_from, None);
    source.apply_start_bookmark(resolved.data).await.unwrap();
    drain(&source).await;
    assert_eq!(since_of(&server, "us").await, vec!["50"]);
}

#[tokio::test]
async fn buffered_single_entry_writes_per_entry_form() {
    let server = two_entry_feed().await;
    let source = RestStream::new(one_entry(&server, "us")).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let (records, bookmark) = source.fetch_with_context_incremental(&ctx).await.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(bookmark, Some(json!({"requests": {US: 50, "~": 50}})));
}

#[tokio::test]
async fn the_buffered_read_keeps_a_bookmark_per_entry() {
    let server = two_entry_feed().await;
    let source = RestStream::new(two_entries(&server)).unwrap();
    let ctx: HashMap<String, Value> = HashMap::new();
    let (records, bookmark) = source.fetch_with_context_incremental(&ctx).await.unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(bookmark, Some(json!({"requests": {EU: 100, US: 50}})));
}

/// A parent context with one `requests:` entry merges into that entry.
#[tokio::test]
async fn a_parent_context_merges_into_a_single_entry() {
    let server = two_entry_feed().await;
    let config = RestStreamConfig::new(&server.uri(), "/items/{region}")
        .records_path("$.data[*]")
        .pagination(PaginationStyle::None)
        .add_partition(HashMap::from([("region".to_string(), json!("eu"))]));
    let ctx: HashMap<String, Value> = HashMap::from([("parent".to_string(), json!(1))]);
    let (records, _) = RestStream::new(config)
        .unwrap()
        .fetch_with_context_incremental(&ctx)
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
}
