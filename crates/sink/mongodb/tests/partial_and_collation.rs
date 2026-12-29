//! R320 (a keyed page's per-row outcomes name only the refused ops) and
//! R79 (keys a collation equates apply in page order) against a real MongoDB,
//! on a server with `bulkWrite` (8.0) and one without.

#![allow(deprecated)]

use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_mongodb::{MongoSink, MongoSinkConfig};
use futures::TryStreamExt;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use serde_json::json;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mongo::Mongo;

const DB: &str = "testdb";
const COLLECTION: &str = "docs";

async fn start(tag: Option<&'static str>) -> (ContainerAsync<Mongo>, String) {
    let container: ContainerAsync<Mongo> = match tag {
        Some(tag) => faucet_conformance::containers::start(|| Mongo::default().with_tag(tag)).await,
        None => faucet_conformance::containers::start(Mongo::default).await,
    };
    let port = container.get_host_port_ipv4(27017).await.expect("port");
    (
        container,
        format!("mongodb://127.0.0.1:{port}/?directConnection=true"),
    )
}

fn config(uri: &str, key: &str) -> MongoSinkConfig {
    let mut c = MongoSinkConfig::new(uri, DB, COLLECTION);
    c.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec![key.to_string()],
        delete_marker: Some(DeleteMarker {
            field: "__op".into(),
            values: vec!["d".into()],
        }),
        rollback: None,
    };
    c
}

async fn docs(uri: &str) -> Vec<Document> {
    Client::with_uri_str(uri)
        .await
        .unwrap()
        .database(DB)
        .collection::<Document>(COLLECTION)
        .find(doc! {})
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collation_that_equates_keys_still_applies_them_in_page_order() {
    for tag in [Some("8.0"), None] {
        let (_c, uri) = start(tag).await;
        let db = Client::with_uri_str(&uri).await.unwrap().database(DB);
        db.run_command(doc! {
            "create": COLLECTION,
            "collation": {"locale": "en", "strength": 2},
        })
        .await
        .unwrap();
        // The unique index on `k` makes the collation decide document identity.
        db.run_command(doc! {
            "createIndexes": COLLECTION,
            "indexes": [{"key": {"k": 1}, "name": "k_1", "unique": true}],
        })
        .await
        .unwrap();
        let sink = MongoSink::new(config(&uri, "k")).await.unwrap();
        // upsert "ABC", then delete "abc": the document ends absent.
        sink.write_batch(&[
            json!({"k": "ABC", "v": 1, "__op": "u"}),
            json!({"k": "abc", "__op": "d"}),
        ])
        .await
        .unwrap();
        assert!(docs(&uri).await.is_empty(), "{tag:?}: delete after upsert");
        // delete "ABC" then upsert "abc": the document ends present.
        sink.write_batch(&[
            json!({"k": "ABC", "__op": "d"}),
            json!({"k": "abc", "v": 2, "__op": "u"}),
        ])
        .await
        .unwrap();
        let d = docs(&uri).await;
        assert_eq!(d.len(), 1, "{tag:?}: upsert after delete");
        assert_eq!(d[0].get_i64("v").unwrap(), 2i64);
        // Non-ASCII case twins are ordered too (the fold is conservative).
        sink.write_batch(&[
            json!({"k": "É", "v": 3, "__op": "u"}),
            json!({"k": "é", "__op": "d"}),
        ])
        .await
        .unwrap();
        assert_eq!(docs(&uri).await.len(), 1, "{tag:?}: non-ASCII twins");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_refused_op_fails_its_rows() {
    for tag in [Some("8.0"), None] {
        let (_c, uri) = start(tag).await;
        let db = Client::with_uri_str(&uri).await.unwrap().database(DB);
        db.run_command(doc! {
            "createIndexes": COLLECTION,
            "indexes": [{"key": {"name": 1}, "name": "name_1", "unique": true}],
        })
        .await
        .unwrap_or_default();
        let sink = MongoSink::new(config(&uri, "_id")).await.unwrap();
        sink.write_batch(&[json!({"_id": 1, "name": "taken", "__op": "u"})])
            .await
            .unwrap();
        let out = sink
            .write_batch_partial(&[
                json!({"_id": 10, "name": "a", "__op": "u"}),
                json!({"_id": 2, "name": "taken", "__op": "u"}),
                json!({"_id": 11, "name": "b", "__op": "u"}),
            ])
            .await
            .unwrap();
        assert!(out[0].is_ok() && out[2].is_ok(), "{tag:?}: {out:?}");
        assert!(out[1].is_err(), "{tag:?}: {out:?}");
        let mut ids: Vec<i64> = docs(&uri)
            .await
            .iter()
            .map(|d| d.get_i64("_id").unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1i64, 10, 11], "{tag:?}: the other rows landed");
    }
}
