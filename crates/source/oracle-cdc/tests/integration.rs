//! LogMiner CDC end-to-end against Oracle Free 23ai. Skips cleanly without
//! Docker or Oracle Instant Client.

mod common;

use std::collections::HashMap;
use std::time::Duration;

use faucet_common_oracle::OracleConnectionConfig;
use faucet_common_oracle::oracle;
use faucet_core::Source;
use faucet_source_oracle_cdc::{OracleCdcSource, OracleCdcSourceConfig, StartPosition};
use futures::StreamExt;
use serde_json::{Value, json};

async fn drain(source: &OracleCdcSource) -> (Vec<Value>, Option<Value>, usize) {
    let ctx = HashMap::new();
    let mut s = source.stream_pages(&ctx, 0);
    let (mut records, mut bookmark, mut pages) = (Vec::new(), None, 0);
    while let Some(p) = s.next().await {
        let p = p.expect("page");
        if !p.records.is_empty() {
            pages += 1;
        }
        records.extend(p.records);
        if p.bookmark.is_some() {
            bookmark = p.bookmark;
        }
    }
    (records, bookmark, pages)
}

/// Drain until the stream ends or fails; the error, if any.
async fn drain_err(source: &OracleCdcSource) -> Option<String> {
    let ctx = HashMap::new();
    let mut s = source.stream_pages(&ctx, 0);
    while let Some(p) = s.next().await {
        if let Err(e) = p {
            return Some(e.to_string());
        }
    }
    None
}

fn cfg(conn: &OracleConnectionConfig) -> OracleCdcSourceConfig {
    let mut c = OracleCdcSourceConfig::new(conn.clone(), vec!["FAUCET.CDC_T".into()]);
    c.idle_timeout = Duration::from_secs(4);
    c.poll_interval = Duration::from_millis(500);
    c
}

fn first_scn(records: &[Value]) -> u64 {
    records
        .iter()
        .filter_map(|r| r["scn"].as_u64())
        .min()
        .unwrap()
}

fn dml_ops(records: &[Value]) -> Vec<String> {
    records
        .iter()
        .filter(|r| r["table"] == "CDC_T")
        .map(|r| {
            let img = if r["op"] == "d" {
                &r["before"]
            } else {
                &r["after"]
            };
            format!("{}:{}", r["op"].as_str().unwrap(), img["ID"])
        })
        .collect()
}

/// Open a session that inserts without committing; commit it later.
async fn open_txn(conn: &OracleConnectionConfig, sql: &'static str) -> oracle::Connection {
    let conn = conn.clone();
    tokio::task::spawn_blocking(move || {
        let c = oracle::Connection::connect(
            &conn.username,
            &conn.password,
            conn.resolve_connect_string().unwrap(),
        )
        .unwrap();
        c.execute(sql, &[]).unwrap();
        c
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle_logminer_cdc_end_to_end() {
    let Some((container, conn)) = common::start_oracle().await else {
        return;
    };
    common::enable_logminer(&container, &conn).await;
    common::exec(
        &conn,
        &[
            "CREATE TABLE CDC_T (ID NUMBER(10) PRIMARY KEY, NAME VARCHAR2(50), AMT NUMBER(12,2), \
           NOTE CLOB, TS TIMESTAMP(6))",
        ],
    )
    .await;

    let err = OracleCdcSource::new(cfg(&conn))
        .await
        .err()
        .expect("keyless logging rejected");
    assert!(
        err.to_string()
            .contains("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"),
        "{err}"
    );
    common::exec(
        &conn,
        &["ALTER TABLE CDC_T ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"],
    )
    .await;
    let source = OracleCdcSource::new(cfg(&conn)).await.expect("source");
    source.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "oracle-cdc",
        ),
    ));
    let caps = source.capabilities();
    assert!(caps.reports_lag() && caps.table_routing());
    assert!(source.supports_exactly_once());
    let key = source.state_key().unwrap();
    assert!(
        key.starts_with("oracle-cdc:")
            && key.contains("FREEPDB1")
            && key.ends_with(":FAUCET.CDC_T"),
        "{key}"
    );
    assert_eq!(
        source.legacy_state_keys(),
        vec!["oracle-cdc:FREEPDB1:FAUCET.CDC_T".to_string()]
    );
    let report = source
        .check(&faucet_core::check::CheckContext::default())
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 0, "{report:?}");

    assert!(source.config_schema()["properties"]["tables"].is_object());
    assert!(
        source.dataset_uri().ends_with("?tables=FAUCET.CDC_T"),
        "{}",
        source.dataset_uri()
    );
    assert_eq!(source.lag().await.unwrap(), None, "no position yet");
    let anchor = source
        .capture_resume_position()
        .await
        .unwrap()
        .expect("position");
    // #843: the anchor is a real position, never SCN 0.
    assert!(
        anchor["restart_scn"].as_u64().is_some_and(|s| s > 0),
        "{anchor}"
    );
    // R98: the mirror anchor carries the incarnation it was taken in, so a
    // RESETLOGS between the capture and the first read is refused.
    assert!(
        anchor["resetlogs_scn"].as_u64().is_some_and(|s| s > 0),
        "{anchor}"
    );
    common::exec(
        &conn,
        &[
            "INSERT INTO CDC_T VALUES (1, 'it''s', 12.5, 'short note', TIMESTAMP '2024-01-02 03:04:05.5')",
            "INSERT INTO CDC_T (ID, NAME) VALUES (2, 'two')",
        ],
    )
    .await;
    common::exec(
        &conn,
        &["UPDATE CDC_T SET NAME = 'uno', AMT = NULL WHERE ID = 1"],
    )
    .await;
    common::exec(&conn, &["DELETE FROM CDC_T WHERE ID = 2"]).await;
    common::exec(
        &conn,
        &[
            "DECLARE c CLOB; BEGIN c := RPAD('a', 5000, 'a') || RPAD('b', 3000, 'b'); \
             INSERT INTO CDC_T (ID, NOTE) VALUES (3, c); END;",
        ],
    )
    .await;
    // Rolled back work and a savepoint undo must never surface.
    let rb = open_txn(&conn, "INSERT INTO CDC_T (ID) VALUES (90)").await;
    tokio::task::spawn_blocking(move || rb.rollback().unwrap())
        .await
        .unwrap();
    common::exec(
        &conn,
        &[
            "INSERT INTO CDC_T (ID) VALUES (4)",
            "SAVEPOINT sp",
            "INSERT INTO CDC_T (ID) VALUES (91)",
            "ROLLBACK TO sp",
        ],
    )
    .await;

    source.apply_start_bookmark(anchor.clone()).await.unwrap();
    let behind = source.lag().await.unwrap().expect("lag behind the anchor");
    assert!(behind.seconds.is_some() && behind.bytes.is_none() && behind.events.is_none());
    let (records, bookmark, pages) = drain(&source).await;
    assert_eq!(
        source.record_table(&records[0]).as_deref(),
        Some("FAUCET.CDC_T")
    );
    let end = bookmark.clone().expect("bookmark");
    assert_eq!(source.position_le(&end, &end), Some(true));
    assert_eq!(source.position_le(&end, &json!("not a position")), None);
    assert!(
        records
            .iter()
            .all(|r| source.record_covered(r, &end) == Some(true)),
        "every emitted change is covered by the position after it"
    );
    assert_eq!(source.record_covered(&records[0], &anchor), Some(false));
    let after = source.lag().await.unwrap().expect("lag after capture");
    assert!(after.seconds.unwrap() < 600.0, "{after:?}");
    let ancient = OracleCdcSource::new(cfg(&conn)).await.expect("source");
    ancient
        .apply_start_bookmark(json!({"commit_scn": 1, "restart_scn": 1, "committed_xids": []}))
        .await
        .unwrap();
    assert_eq!(
        ancient.lag().await.unwrap(),
        None,
        "unmapped SCN reports no lag"
    );
    assert_eq!(
        dml_ops(&records),
        vec!["i:1", "i:2", "u:1", "d:2", "i:3", "i:4"],
        "{:?}",
        records
            .iter()
            .map(|r| format!("{} {} {}", r["op"], r["table"], r["after"]["ID"]))
            .collect::<Vec<_>>()
    );
    // CDC-M3: the five small transactions were committed before the read, so
    // they are coalesced (default `batch_size`) into one page, cut at the end
    // of the mined window, whose bookmark is the last transaction's.
    assert_eq!(pages, 1, "small transactions coalesce into one page");
    // With `batch_size: 1` every transaction is due at once: a page per
    // transaction, the same records in the same order.
    let mut per_txn_cfg = cfg(&conn);
    per_txn_cfg.batch_size = 1;
    let per_txn = OracleCdcSource::new(per_txn_cfg).await.expect("source");
    per_txn.apply_start_bookmark(anchor.clone()).await.unwrap();
    let (records_1, bookmark_1, pages_1) = drain(&per_txn).await;
    assert_eq!(pages_1, 5, "one page per committed transaction");
    assert_eq!(dml_ops(&records_1), dml_ops(&records));
    assert!(bookmark_1.is_some());
    let first = &records[0];
    assert_eq!(first["schema"], "FAUCET");
    assert_eq!(
        first["after"],
        json!({"ID": 1, "NAME": "it's", "AMT": 12.5, "NOTE": "short note", "TS": "2024-01-02T03:04:05.500000"})
    );
    let upd = records.iter().find(|r| r["op"] == "u").unwrap();
    assert_eq!(upd["before"]["NAME"], "it's");
    assert_eq!(upd["after"]["NAME"], "uno");
    assert_eq!(upd["after"]["AMT"], Value::Null);
    let big = records.iter().find(|r| r["after"]["ID"] == 3).unwrap();
    let note = big["after"]["NOTE"].as_str().unwrap();
    assert_eq!(note.len(), 8000);
    assert!(note.starts_with("aaaa") && note.ends_with("bbbb"));
    let bookmark = bookmark.expect("bookmark");

    // Resume: nothing re-emitted, new changes captured once.
    common::exec(&conn, &["INSERT INTO CDC_T (ID) VALUES (5)"]).await;
    source.apply_start_bookmark(bookmark.clone()).await.unwrap();
    let (records, bookmark2, _) = drain(&source).await;
    assert_eq!(dml_ops(&records), vec!["i:5"], "{records:#?}");

    // A transaction open across the anchor is captured whole.
    let open = open_txn(&conn, "INSERT INTO CDC_T (ID) VALUES (6)").await;
    let anchor = source.capture_resume_position().await.unwrap().unwrap();
    tokio::task::spawn_blocking(move || {
        open.execute("INSERT INTO CDC_T (ID) VALUES (7)", &[])
            .unwrap();
        open.commit().unwrap();
    })
    .await
    .unwrap();
    source.apply_start_bookmark(anchor).await.unwrap();
    let (records, bookmark3, _) = drain(&source).await;
    assert_eq!(dml_ops(&records), vec!["i:6", "i:7"], "{records:#?}");
    let pre_ddl_scn = first_scn(&records);
    let _ = bookmark2;

    // DDL and TRUNCATE surface as envelopes cdc_unwrap drops.
    common::exec(
        &conn,
        &[
            "ALTER TABLE CDC_T ADD (EXTRA NUMBER)",
            "INSERT INTO CDC_T (ID, EXTRA) VALUES (8, 42)",
        ],
    )
    .await;
    common::exec(&conn, &["TRUNCATE TABLE CDC_T"]).await;
    source
        .apply_start_bookmark(bookmark3.unwrap())
        .await
        .unwrap();
    let (records, bookmark4, _) = drain(&source).await;
    let ops: Vec<&str> = records.iter().map(|r| r["op"].as_str().unwrap()).collect();
    assert!(ops.contains(&"ddl") && ops.contains(&"truncate"), "{ops:?}");
    let eight = records
        .iter()
        .find(|r| r["after"]["ID"] == 8)
        .expect("row 8");
    assert_eq!(eight["after"]["EXTRA"], 42, "metadata reloads after DDL");

    // Re-mining redo written before the DDL is a dictionary mismatch: fail loudly.
    assert!(bookmark4.is_some());
    let before_ddl = serde_json::json!({"commit_scn": 1, "restart_scn": pre_ddl_scn - 1});
    source.apply_start_bookmark(before_ddl).await.unwrap();
    let ctx = HashMap::new();
    let mut s = source.stream_pages(&ctx, 0);
    let mut failed = None;
    while let Some(p) = s.next().await {
        if let Err(e) = p {
            failed = Some(e);
            break;
        }
    }
    drop(s);
    assert!(
        failed
            .expect("mismatch surfaces")
            .to_string()
            .contains("dictionary mismatch")
    );

    // Aggregate mode and a fresh `earliest` start, on a table with no DDL history.
    common::exec(
        &conn,
        &[
            "CREATE TABLE CDC_E (ID NUMBER PRIMARY KEY)",
            "ALTER TABLE CDC_E ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            "INSERT INTO CDC_E VALUES (9)",
        ],
    )
    .await;
    let mut agg = cfg(&conn);
    agg.tables = vec!["FAUCET.CDC_E".into()];
    agg.batch_size = 0;
    agg.start_position = StartPosition::Earliest;
    let agg = OracleCdcSource::new(agg).await.unwrap();
    let all = agg.fetch_all().await.unwrap();
    assert!(all.iter().any(|r| r["after"]["ID"] == 9), "{all:#?}");

    // A fresh `current` start anchors and captures nothing historical.
    let fresh = OracleCdcSource::new(cfg(&conn)).await.unwrap();
    let (records, bookmark, _) = drain(&fresh).await;
    assert!(records.is_empty(), "{records:#?}");
    assert!(bookmark.is_some());

    // Mining from the CDB root registers the log files itself (non-PDB path).
    let out = common::sysdba(
        &container,
        "CREATE USER C##CDC IDENTIFIED BY cdcpw CONTAINER=ALL;
GRANT CREATE SESSION, CREATE TABLE, UNLIMITED TABLESPACE, LOGMINING, SELECT ANY TRANSACTION, SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE TO C##CDC CONTAINER=ALL;",
    )
    .await;
    assert!(out.contains("Grant succeeded"), "{out}");
    let root =
        OracleConnectionConfig::new("127.0.0.1", conn.port.unwrap(), "FREE", "C##CDC", "cdcpw");
    common::exec(
        &root,
        &[
            "CREATE TABLE RT (ID NUMBER PRIMARY KEY, V VARCHAR2(10))",
            "ALTER TABLE RT ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
        ],
    )
    .await;
    let mut root_cfg = cfg(&root);
    root_cfg.tables = vec!["C##CDC.RT".into()];
    let root_src = OracleCdcSource::new(root_cfg).await.expect("root source");
    let anchor = root_src.capture_resume_position().await.unwrap().unwrap();
    common::exec(
        &root,
        &[
            "INSERT INTO RT VALUES (1, 'r')",
            "UPDATE RT SET V = 's' WHERE ID = 1",
        ],
    )
    .await;
    root_src.apply_start_bookmark(anchor).await.unwrap();
    let (records, _, _) = drain(&root_src).await;
    let ops: Vec<String> = records
        .iter()
        .map(|r| format!("{}:{}", r["op"].as_str().unwrap(), r["after"]["V"]))
        .collect();
    assert_eq!(ops, vec!["i:\"s\""], "{records:#?}");

    // #862 L-058: LOB reassembly and XMLType edges, and the PDB incarnation
    // recorded in the bookmark.
    common::exec(
        &conn,
        &[
            "CREATE TABLE CDC_L (ID NUMBER PRIMARY KEY, NOTE CLOB)",
            "ALTER TABLE CDC_L ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            "DECLARE c CLOB; BEGIN c := RPAD('b', 5000, 'b'); \
             INSERT INTO CDC_L (ID, NOTE) VALUES (2, c); END;",
            "CREATE TABLE CDC_X (ID NUMBER PRIMARY KEY, X XMLTYPE) \
             XMLTYPE COLUMN X STORE AS BINARY XML",
            "ALTER TABLE CDC_X ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            "INSERT INTO CDC_X (ID, X) VALUES (2, XMLTYPE('<a>1</a>'))",
        ],
    )
    .await;
    let mut lob_cfg = cfg(&conn);
    lob_cfg.tables = vec!["FAUCET.CDC_L".into()];
    let lob_src = OracleCdcSource::new(lob_cfg.clone())
        .await
        .expect("lob source");

    // A CLOB LogMiner logs in several pieces, one holding a supplementary-plane
    // character (the later pieces' offsets count it once), comes back whole.
    let anchor = lob_src.capture_resume_position().await.unwrap().unwrap();
    common::exec(
        &conn,
        &[
            "DECLARE c CLOB; BEGIN c := RPAD('x', 4000, 'x') || UNISTR('\\D83D\\DE00') \
             || RPAD('y', 3000, 'y'); INSERT INTO CDC_L (ID, NOTE) VALUES (1, c); END;",
        ],
    )
    .await;
    lob_src.apply_start_bookmark(anchor).await.unwrap();
    let (records, bookmark, _) = drain(&lob_src).await;
    let one = records
        .iter()
        .find(|r| r["after"]["ID"] == 1)
        .expect("row 1");
    let expected = format!("{}\u{1F600}{}", "x".repeat(4000), "y".repeat(3000));
    assert_eq!(one["after"]["NOTE"].as_str(), Some(expected.as_str()));
    let bookmark = bookmark.expect("bookmark");
    assert!(
        bookmark["pdb_incarnation_scn"].as_u64().is_some(),
        "connected to a PDB, the bookmark records its incarnation: {bookmark}"
    );
    assert!(bookmark["resetlogs_scn"].as_u64().is_some(), "{bookmark}");

    // An append to a CLOB whose value predates the window cannot be
    // reassembled: it fails by default and is dropped under `skip`. The value
    // is stored out of row, so only the appended piece is logged (an in-row
    // value is logged whole and reads as a plain update).
    let anchor = lob_src.capture_resume_position().await.unwrap().unwrap();
    common::exec(
        &conn,
        &[
            "DECLARE c CLOB; BEGIN SELECT NOTE INTO c FROM CDC_L WHERE ID = 2 FOR UPDATE; \
             DBMS_LOB.APPEND(c, TO_CLOB(' more')); END;",
        ],
    )
    .await;
    lob_src.apply_start_bookmark(anchor.clone()).await.unwrap();
    let err = drain_err(&lob_src)
        .await
        .expect("a partial LOB write fails");
    assert!(err.contains("partial LOB write"), "{err}");
    let mut skip_cfg = lob_cfg.clone();
    skip_cfg.on_unsupported = faucet_source_oracle_cdc::OnUnsupported::Skip;
    let skipping = OracleCdcSource::new(skip_cfg).await.unwrap();
    skipping.apply_start_bookmark(anchor).await.unwrap();
    let (records, _, _) = drain(&skipping).await;
    assert!(
        records.iter().all(|r| r["after"]["ID"] != 2),
        "a reassembled guess never surfaces: {records:#?}"
    );

    // A binary XMLType update is logged as XML document pieces LogMiner
    // cannot render as SQL.
    let mut xml_cfg = cfg(&conn);
    xml_cfg.tables = vec!["FAUCET.CDC_X".into()];
    let xml_src = OracleCdcSource::new(xml_cfg.clone())
        .await
        .expect("xml source");
    let anchor = xml_src.capture_resume_position().await.unwrap().unwrap();
    common::exec(
        &conn,
        &["UPDATE CDC_X SET X = XMLTYPE('<a>2</a>') WHERE ID = 2"],
    )
    .await;
    xml_src.apply_start_bookmark(anchor.clone()).await.unwrap();
    let err = drain_err(&xml_src)
        .await
        .expect("a binary XMLType change fails by default");
    assert!(
        err.contains("binary XMLType") || err.contains("cannot decode"),
        "{err}"
    );
    xml_cfg.on_unsupported = faucet_source_oracle_cdc::OnUnsupported::Skip;
    let skipping = OracleCdcSource::new(xml_cfg).await.unwrap();
    skipping.apply_start_bookmark(anchor).await.unwrap();
    assert!(drain_err(&skipping).await.is_none(), "skip drops it");

    // Misconfiguration is reported up front.
    let missing = OracleCdcSource::new(OracleCdcSourceConfig {
        tables: vec!["FAUCET.NOPE".into()],
        ..cfg(&conn)
    })
    .await;
    assert!(missing.err().unwrap().to_string().contains("not visible"));
}
