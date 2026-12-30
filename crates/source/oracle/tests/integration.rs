//! End-to-end tests against Oracle Free 23ai (`gvenzl/oracle-free:23-slim`).
//! Skips cleanly without Docker or Oracle Instant Client.

mod common;

use std::collections::HashMap;

use faucet_core::{Source, StreamPage};
use faucet_source_oracle::{OracleReplication, OracleSource, OracleSourceConfig, ShardConfig};
use futures::StreamExt;
use serde_json::{Value, json};

async fn drain(source: &OracleSource) -> Vec<StreamPage> {
    let ctx = HashMap::new();
    let mut s = source.stream_pages(&ctx, 0);
    let mut out = Vec::new();
    while let Some(p) = s.next().await {
        out.push(p.expect("page"));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle_query_source_end_to_end() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    common::exec(
        &conn,
        &[
            "CREATE TABLE T_TYPES (ID NUMBER(10) PRIMARY KEY, BIG NUMBER(38), AMOUNT NUMBER(30,10), \
             RATIO BINARY_DOUBLE, NAME VARCHAR2(50), NOTE CLOB, BIN RAW(8), BLOBV BLOB, \
             D DATE, TS TIMESTAMP(6), TSZ TIMESTAMP(6) WITH TIME ZONE, \
             IDS INTERVAL DAY(2) TO SECOND(6), IYM INTERVAL YEAR(2) TO MONTH, DOC JSON, \
             UPDATED_AT NUMBER(10))",
            "INSERT INTO T_TYPES VALUES (1, 123456789012345678901234567890, 12345678901234567.25, \
             1.5, 'alice', 'long note', HEXTORAW('0102'), HEXTORAW('FF'), \
             DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05.5', \
             TIMESTAMP '2024-01-02 03:04:05 +05:30', INTERVAL '1 02:03:04.5' DAY TO SECOND, \
             INTERVAL '1-2' YEAR TO MONTH, JSON('{\"a\":1}'), 10)",
            "INSERT INTO T_TYPES (ID, NAME, UPDATED_AT) VALUES (2, 'bob', 20)",
            "INSERT INTO T_TYPES (ID, NAME, UPDATED_AT) VALUES (3, NULL, 30)",
        ],
    )
    .await;

    // Full read + exact type mapping.
    let mut cfg = OracleSourceConfig::new(
        conn.clone(),
        "SELECT ID, BIG, AMOUNT, RATIO, NAME, NOTE, BIN, BLOBV, D, TS, TSZ, IDS, IYM, \
         JSON_SERIALIZE(DOC RETURNING CLOB) AS DOC FROM T_TYPES ORDER BY ID;",
    );
    cfg.json_columns = vec!["DOC".into()];
    cfg.batch_size = 2;
    let source = OracleSource::new(cfg).await.expect("source");
    source.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "oracle",
        ),
    ));
    let pages = drain(&source).await;
    let rows: Vec<Value> = pages.iter().flat_map(|p| p.records.clone()).collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(pages[0].records.len(), 2, "batch_size bounds pages");
    let r = &rows[0];
    assert_eq!(r["ID"], json!(1));
    assert_eq!(r["BIG"], json!("123456789012345678901234567890"));
    assert_eq!(r["AMOUNT"], json!("12345678901234567.25"));
    assert_eq!(r["RATIO"], json!(1.5));
    assert_eq!(r["NAME"], json!("alice"));
    assert_eq!(r["NOTE"], json!("long note"));
    assert_eq!(r["BIN"], json!("AQI="));
    assert_eq!(r["BLOBV"], json!("/w=="));
    assert_eq!(r["D"], json!("2024-01-02T00:00:00"));
    assert_eq!(r["TS"], json!("2024-01-02T03:04:05.500000"));
    assert_eq!(r["TSZ"], json!("2024-01-02T03:04:05.000000+05:30"));
    assert_eq!(r["IDS"], json!("P1DT2H3M4.5S"));
    assert_eq!(r["IYM"], json!("P1Y2M"));
    assert_eq!(r["DOC"], json!({"a": 1}));
    assert_eq!(rows[2]["NAME"], Value::Null);
    let (all, bm) = source.fetch_all_incremental().await.expect("fetch_all");
    assert_eq!(all.len(), 3);
    assert_eq!(bm, None);

    // Incremental with server pushdown and a resumed bookmark.
    let mut inc = OracleSourceConfig::new(
        conn.clone(),
        "SELECT ID, UPDATED_AT FROM T_TYPES WHERE UPDATED_AT >= :bookmark AND ID < :1",
    );
    inc.params = vec![json!(100)];
    inc.replication = OracleReplication::Incremental {
        column: "UPDATED_AT".into(),
        initial_value: json!(11),
    };
    let source = OracleSource::new(inc).await.expect("source");
    let key = source.state_key().unwrap();
    assert!(
        key.starts_with("oracle:") && key.contains("FREEPDB1"),
        "{key}"
    );
    let legacy = source.legacy_state_keys();
    assert_eq!(
        legacy.len(),
        1,
        "the pre-host-scope key is offered for migration"
    );
    assert!(legacy[0].starts_with("oracle:FREEPDB1:"), "{legacy:?}");
    let pages = drain(&source).await;
    let rows: Vec<Value> = pages.iter().flat_map(|p| p.records.clone()).collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        pages.last().unwrap().bookmark.as_ref().unwrap()["value"],
        json!(30)
    );
    // A bare bookmark from an earlier release re-reads its value once.
    source.apply_start_bookmark(json!(20)).await.unwrap();
    let (rows, bm) = source.fetch_all_incremental().await.unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"ID": 2, "UPDATED_AT": 20}),
            json!({"ID": 3, "UPDATED_AT": 30})
        ]
    );
    assert_eq!(bm.unwrap()["value"], json!(30));

    // SQL-41: the documented push-down on a DATE / TIMESTAMP cursor binds the
    // ISO bookmark (with its `T`) as a timestamp, not NLS-formatted text.
    for (column, initial) in [
        ("D", "1970-01-01T00:00:00"),
        ("TS", "1970-01-01T00:00:00"),
        ("TSZ", "1970-01-01T00:00:00+00:00"),
    ] {
        let mut temporal = OracleSourceConfig::new(
            conn.clone(),
            format!("SELECT ID, {column} FROM T_TYPES WHERE {column} >= :bookmark"),
        );
        temporal.replication = OracleReplication::Incremental {
            column: column.into(),
            initial_value: json!(initial),
        };
        let source = OracleSource::new(temporal).await.expect("source");
        let (rows, bm) = source.fetch_all_incremental().await.expect(column);
        assert_eq!(rows.len(), 1, "{column}: {rows:?}");
        let bm = bm.expect("bookmark");
        source.apply_start_bookmark(bm).await.unwrap();
        let (again, _) = source.fetch_all_incremental().await.expect(column);
        assert!(again.is_empty(), "{column} resumes past its bookmark");
    }

    // #862 M-067: a VARCHAR2 cursor holding ISO-8601 text keeps working —
    // the timestamp bind is refused by the column's NLS conversion, and the
    // query runs again with the bookmark bound as text.
    common::exec(
        &conn,
        &[
            "CREATE TABLE T_ISO (ID NUMBER, STAMP VARCHAR2(40))",
            "INSERT INTO T_ISO VALUES (1, '2024-01-01T00:00:00Z')",
            "INSERT INTO T_ISO VALUES (2, '2024-02-01T00:00:00Z')",
        ],
    )
    .await;
    let mut iso = OracleSourceConfig::new(
        conn.clone(),
        "SELECT ID, STAMP FROM T_ISO WHERE STAMP >= :bookmark ORDER BY ID",
    );
    iso.replication = OracleReplication::Incremental {
        column: "STAMP".into(),
        initial_value: json!("2024-01-15T00:00:00Z"),
    };
    let source = OracleSource::new(iso).await.expect("source");
    let (rows, bm) = source.fetch_all_incremental().await.expect("text cursor");
    assert_eq!(
        rows,
        vec![json!({"ID": 2, "STAMP": "2024-02-01T00:00:00Z"})]
    );
    assert_eq!(bm.unwrap()["value"], json!("2024-02-01T00:00:00Z"));

    // A row committed after a run with the cursor value that run ended on
    // (DATE has one-second resolution) is delivered by the next run.
    common::exec(
        &conn,
        &[
            "CREATE TABLE T_INC (ID NUMBER, UPDATED_AT DATE)",
            "INSERT INTO T_INC VALUES (1, DATE '2024-01-01')",
            "INSERT INTO T_INC VALUES (2, TIMESTAMP '2024-01-02 12:00:00')",
        ],
    )
    .await;
    let mut ties = OracleSourceConfig::new(conn.clone(), "SELECT ID, UPDATED_AT FROM T_INC");
    ties.replication = OracleReplication::Incremental {
        column: "UPDATED_AT".into(),
        initial_value: json!("1970-01-01T00:00:00"),
    };
    let source = OracleSource::new(ties).await.expect("source");
    let (rows, bm) = source.fetch_all_incremental().await.expect("run 1");
    assert_eq!(rows.len(), 2);
    source.apply_start_bookmark(bm.unwrap()).await.unwrap();
    common::exec(
        &conn,
        &[
            "INSERT INTO T_INC VALUES (3, TIMESTAMP '2024-01-02 12:00:00')",
            "INSERT INTO T_INC VALUES (4, DATE '2024-01-03')",
        ],
    )
    .await;
    let (rows, _) = source.fetch_all_incremental().await.expect("run 2");
    let ids: Vec<i64> = rows.iter().map(|r| r["ID"].as_i64().unwrap()).collect();
    assert_eq!(
        ids,
        vec![3, 4],
        "the tied row is kept, the emitted one dropped"
    );

    // PK-range sharding covers every row exactly once.
    let mut sharded = OracleSourceConfig::new(conn.clone(), "SELECT ID FROM T_TYPES");
    sharded.shard = Some(ShardConfig { key: "ID".into() });
    let source = OracleSource::new(sharded).await.expect("source");
    assert!(source.is_shardable());
    let shards = source.enumerate_shards(2).await.expect("shards");
    assert!(shards.len() >= 2, "{shards:?}");
    let mut ids = Vec::new();
    for s in &shards {
        source.apply_shard(s).await.unwrap();
        for p in drain(&source).await {
            ids.extend(p.records.iter().map(|r| r["ID"].as_i64().unwrap()));
        }
    }
    ids.sort();
    assert_eq!(ids, vec![1, 2, 3]);
    source
        .apply_shard(&faucet_core::ShardSpec::whole())
        .await
        .unwrap();
    assert_eq!(
        drain(&source)
            .await
            .iter()
            .map(|p| p.records.len())
            .sum::<usize>(),
        3
    );

    assert!(source.config_schema()["properties"]["query"].is_object());
    assert!(
        source.dataset_uri().starts_with("oracle://127.0.0.1:"),
        "{}",
        source.dataset_uri()
    );
    assert_eq!(
        source.state_key(),
        None,
        "full replication keeps no bookmark"
    );
    let mut text_key = OracleSourceConfig::new(conn.clone(), "SELECT NAME FROM T_TYPES");
    text_key.shard = Some(ShardConfig { key: "NAME".into() });
    let err = OracleSource::new(text_key)
        .await
        .unwrap()
        .enumerate_shards(2)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("integer-valued"), "{err}");

    // Discovery and the preflight probe.
    let ds = source.discover().await.expect("discover");
    let t = ds
        .iter()
        .find(|d| d.name == "FAUCET.T_TYPES")
        .expect("T_TYPES discovered");
    assert_eq!(t.config_patch["json_columns"], json!(["DOC"]));
    assert_eq!(t.primary_key, Some(vec!["ID".to_string()]));
    assert_eq!(
        t.schema.as_ref().unwrap()["properties"]["ID"]["type"],
        json!(["integer", "string"])
    );
    let report = source
        .check(&faucet_core::check::CheckContext::default())
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 0, "{report:?}");

    // A bad query surfaces as a typed error, not a panic or a silent empty stream.
    let bad = OracleSource::new(OracleSourceConfig::new(conn.clone(), "SELECT * FROM NOPE"))
        .await
        .unwrap();
    let ctx = HashMap::new();
    let mut s = bad.stream_pages(&ctx, 0);
    let err = s.next().await.expect("an item").unwrap_err();
    assert!(err.to_string().contains("ORA-00942"), "{err}");
    let dup = OracleSource::new(OracleSourceConfig::new(
        conn.clone(),
        "SELECT 1 AS ID, 2 AS ID FROM DUAL",
    ))
    .await
    .unwrap();
    let err = dup.fetch_all().await.expect_err("a column would vanish");
    assert!(
        err.to_string()
            .contains("Oracle query returns two columns named \"ID\""),
        "{err}"
    );
    let native = OracleSource::new(OracleSourceConfig::new(conn, "SELECT DOC FROM T_TYPES"))
        .await
        .unwrap();
    let err = native.fetch_all().await.unwrap_err();
    assert!(err.to_string().contains("JSON_SERIALIZE"), "{err}");
}

// R160: dropping a stream whose statement is still executing breaks that
// statement, so the pool's only session is free again for the next read.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_stream_breaks_the_running_statement_and_the_pool_is_reusable() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    let mut cfg = OracleSourceConfig::new(
        conn,
        "SELECT COUNT(*) AS N FROM (SELECT 1 FROM all_objects a, all_objects b, all_objects c, \
         all_objects d WHERE ROWNUM <= {n})",
    );
    cfg.max_connections = 1;
    let source = OracleSource::new(cfg).await.expect("source");
    let long = HashMap::from([("n".to_string(), json!(100_000_000_000_000_i64))]);
    {
        let mut stream = source.stream_pages(&long, 0);
        let first = tokio::time::timeout(std::time::Duration::from_secs(3), stream.next()).await;
        assert!(first.is_err(), "the statement is still executing");
        // the stream is dropped here: its guard breaks the statement
    }
    let small = HashMap::from([("n".to_string(), json!(10))]);
    let rows = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        source.fetch_with_context(&small),
    )
    .await
    .expect("the session was released promptly")
    .expect("the next read on the same pool works");
    assert_eq!(rows[0]["N"], json!(10));
}
