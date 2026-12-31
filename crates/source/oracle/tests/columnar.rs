//! Differential tests for the opt-in scalar columnar read (#1191), against
//! Oracle Free 23ai (skipped without Docker or Oracle Instant Client): over a
//! typed corpus the scalar read must equal the row read value for value, key
//! for key, page for page, with the same non-finite count, and a column the
//! batch cannot hold exactly must make the whole statement a row read.
#![cfg(feature = "arrow")]

mod common;

use std::collections::HashMap;

use faucet_common_oracle::OracleConnectionConfig;
use faucet_core::Source;
use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_source_oracle::{OracleReplication, OracleSource, OracleSourceConfig};
use serde_json::json;

const CORPUS_QUERY: &str = "SELECT * FROM COLUMNAR_CORPUS";

async fn corpus(conn: &OracleConnectionConfig) {
    common::exec(
        conn,
        &[
            "CREATE TABLE COLUMNAR_CORPUS (
                ID NUMBER(18,0) PRIMARY KEY,
                SMALL NUMBER(5,0),
                BD BINARY_DOUBLE,
                BF BINARY_FLOAT,
                NAME VARCHAR2(40),
                BODY CLOB,
                RAW_V RAW(8),
                D DATE,
                TS TIMESTAMP(6),
                IDS INTERVAL DAY(2) TO SECOND(6),
                IYM INTERVAL YEAR(2) TO MONTH,
                OK BOOLEAN
            )",
            "INSERT INTO COLUMNAR_CORPUS VALUES (1, 1, 1.0, 0.1, 'a', 'clob', HEXTORAW('00FF'), \
             DATE '2024-02-29', TIMESTAMP '2024-02-29 12:34:56.123456', \
             INTERVAL '1 02:03:04.5' DAY TO SECOND, INTERVAL '1-2' YEAR TO MONTH, TRUE)",
            "INSERT INTO COLUMNAR_CORPUS (ID, BD, OK) VALUES (2, -0.0, FALSE)",
            "INSERT INTO COLUMNAR_CORPUS (ID, SMALL, BD, BF, NAME) VALUES \
             (3, -99999, 1.7976931348623157E308d, -3.4E38f, '')",
            // A NaN and an infinity count as non-finite in both reads.
            "INSERT INTO COLUMNAR_CORPUS (ID, BD, BF) VALUES \
             (4, TO_BINARY_DOUBLE('NaN'), TO_BINARY_FLOAT('Inf'))",
            "INSERT INTO COLUMNAR_CORPUS (ID) VALUES (999999999999999999)",
        ],
    )
    .await;
}

fn config(conn: &OracleConnectionConfig, batch_size: usize, columnar: bool) -> OracleSourceConfig {
    let mut c = OracleSourceConfig::new(conn.clone(), CORPUS_QUERY);
    // The statement is ordered so both reads see the same rows.
    c.query = format!("{CORPUS_QUERY} ORDER BY ID");
    c.batch_size = batch_size;
    c.columnar = columnar;
    c
}

async fn scalar_pages(src: &OracleSource) -> Vec<ScalarReadPage> {
    let ctx = HashMap::new();
    collect_scalar_read(src.stream_scalar_pages(&ctx, 0).expect("scalar read"))
        .await
        .expect("read")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    // Page boundaries: inside the result (2), at its end (5) and past it (100).
    for batch_size in [1, 2, 5, 100] {
        let src = OracleSource::new(config(&conn, batch_size, true))
            .await
            .expect("source");
        faucet_conformance::assert_scalar_matches_rows(&src, &["ID"]).await;
    }
    faucet_conformance::assert_column_order_lane();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_corpus_is_read_as_batches_not_rows() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    let src = OracleSource::new(config(&conn, 2, true))
        .await
        .expect("source");
    let pages = scalar_pages(&src).await;
    assert_eq!(pages.len(), 3);
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Batch(_))),
        "every column in the corpus has a scalar kind"
    );
}

/// Each statement below has one column with no exact scalar kind: the whole
/// statement reads on rows, and equals the row read.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_with_no_scalar_kind_reads_the_whole_statement_on_rows() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    for query in [
        "SELECT ID, CAST(SMALL AS NUMBER(10,2)) AS F FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, CAST(SMALL AS NUMBER(19,0)) AS WIDE FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, CAST(SMALL AS NUMBER) AS ANY_N FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, SMALL * 2 AS COMPUTED FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, CAST(SMALL AS FLOAT) AS FL FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, CAST(TS AS TIMESTAMP WITH TIME ZONE) AS TZ FROM COLUMNAR_CORPUS ORDER BY ID",
        "SELECT ID, CAST(TS AS TIMESTAMP WITH LOCAL TIME ZONE) AS LTZ FROM COLUMNAR_CORPUS ORDER BY ID",
    ] {
        let mut c = config(&conn, 2, true);
        c.query = query.into();
        let src = OracleSource::new(c).await.expect("source");
        let pages = scalar_pages(&src).await;
        assert!(!pages.is_empty(), "{query}");
        assert!(
            pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
            "{query}"
        );
        faucet_conformance::assert_scalar_matches_rows(&src, &["ID"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn json_columns_read_rows() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    let mut c = config(&conn, 2, true);
    c.query = "SELECT ID, NAME FROM COLUMNAR_CORPUS ORDER BY ID".into();
    c.json_columns = vec!["NAME".into()];
    let src = OracleSource::new(c).await.expect("source");
    let pages = scalar_pages(&src).await;
    assert!(pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))));
    faucet_conformance::assert_scalar_matches_rows(&src, &["ID"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    // One-row pages: rows 2..5 are null in most columns.
    let src = OracleSource::new(config(&conn, 1, true))
        .await
        .expect("source");
    faucet_conformance::assert_scalar_matches_rows(&src, &["ID"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_emits_no_page() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    let mut c = config(&conn, 2, true);
    c.query = "SELECT ID FROM COLUMNAR_CORPUS WHERE 1 = 0".into();
    let src = OracleSource::new(c).await.expect("source");
    assert!(scalar_pages(&src).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn incremental_batch_size_zero_and_the_default_read_rows() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    corpus(&conn).await;
    let ctx = HashMap::new();

    let mut inc = config(&conn, 2, true);
    inc.query = "SELECT ID, NAME FROM COLUMNAR_CORPUS WHERE ID >= :bookmark".into();
    inc.replication = OracleReplication::Incremental {
        column: "ID".into(),
        initial_value: json!(0),
    };
    let columnar = OracleSource::new(inc.clone()).await.expect("source");
    assert!(
        columnar.stream_scalar_pages(&ctx, 0).is_none(),
        "an incremental read keeps a bookmark and reads rows"
    );
    assert!(!columnar.capabilities().scalar_columnar());
    inc.columnar = false;
    let rows = OracleSource::new(inc).await.expect("source");
    assert_eq!(
        columnar.fetch_all().await.expect("columnar config, rows"),
        rows.fetch_all().await.expect("rows")
    );

    let zero = OracleSource::new(config(&conn, 0, true)).await.expect("s");
    assert!(zero.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!zero.capabilities().scalar_columnar());
    let off = OracleSource::new(config(&conn, 10, false))
        .await
        .expect("s");
    assert!(off.stream_scalar_pages(&ctx, 0).is_none());
    assert!(!off.capabilities().scalar_columnar());
    let on = OracleSource::new(config(&conn, 10, true)).await.expect("s");
    assert!(on.capabilities().scalar_columnar());
}

/// Needs no database: `columnar` is opt-in.
#[test]
fn columnar_is_off_by_default() {
    let conn = OracleConnectionConfig::new("localhost", 1521, "FREEPDB1", "app", "pw");
    let mut value =
        serde_json::to_value(OracleSourceConfig::new(conn, "SELECT 1 FROM DUAL")).unwrap();
    value.as_object_mut().unwrap().remove("columnar");
    let config: OracleSourceConfig = serde_json::from_value(value).expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}
