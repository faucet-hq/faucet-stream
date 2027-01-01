//! End-to-end tests against Oracle Free 23ai (`gvenzl/oracle-free:23-slim`).
//! Skips cleanly without Docker or Oracle Instant Client.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
mod common;

use faucet_common_oracle::OracleConnectionConfig;
use faucet_core::drift::{ColumnChange, SchemaEvolution};
use faucet_core::{DeleteMarker, Sink, WriteMode, WriteSpec};
use faucet_sink_oracle::{
    IdentifierCase, OnUnknownField, OracleColumnMapping, OracleSink, OracleSinkConfig,
};
use serde_json::json;

async fn count(conn: &OracleConnectionConfig, table: &str) -> usize {
    common::query_strings(conn, &format!("SELECT TO_CHAR(COUNT(*)) FROM {table}")).await[0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap()
}

fn keyed(conn: &OracleConnectionConfig, table: &str, mode: WriteMode) -> OracleSinkConfig {
    let mut cfg = OracleSinkConfig::new(conn.clone(), table);
    cfg.write = WriteSpec {
        write_mode: mode,
        key: vec!["ID".into()],
        delete_marker: Some(DeleteMarker {
            field: "__op".into(),
            values: vec!["d".into()],
        }),
        rollback: None,
    };
    cfg
}

#[tokio::test(flavor = "multi_thread")]
async fn oracle_sink_end_to_end() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };

    // Append into an auto-created table, typed from the first page.
    let sink = OracleSink::new(OracleSinkConfig::new(conn.clone(), "EVENTS"))
        .await
        .expect("sink");
    sink.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Sink,
            "p",
            "r",
            "oracle",
        ),
    ));
    let n = sink
        .write_batch(&[
            json!({"ID": 1, "NAME": "a", "AMOUNT": 1.5, "OK": true, "DOC": {"x": 1}}),
            json!({"ID": 2, "NAME": "b", "AMOUNT": 2}),
        ])
        .await
        .expect("append");
    assert_eq!(n, 2);
    assert_eq!(count(&conn, "EVENTS").await, 2);
    let docs = common::query_strings(&conn, "SELECT DOC FROM EVENTS ORDER BY ID").await;
    assert_eq!(docs, vec![Some("{\"x\":1}".into()), None]);
    let flags = common::query_strings(&conn, "SELECT TO_CHAR(OK) FROM EVENTS ORDER BY ID").await;
    assert_eq!(flags, vec![Some("1".into()), None]);
    assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
    assert!(sink.write_batch_partial(&[]).await.unwrap().is_empty());
    assert!(sink.config_schema()["properties"]["table"].is_object());
    assert_eq!(sink.connector_name(), "oracle");
    assert!(sink.dataset_uri().ends_with("?table=EVENTS"));

    // Exact types into a pre-created table: big NUMBERs, timestamps, binary, intervals.
    common::exec(
        &conn,
        &[
            "CREATE TABLE TYPED (ID NUMBER(38) PRIMARY KEY, AMT NUMBER(30,10), TS TIMESTAMP(6), \
           TSZ TIMESTAMP(6) WITH TIME ZONE, D DATE, BIN RAW(16), B BLOB, IDS INTERVAL DAY(2) TO \
           SECOND(6), IYM INTERVAL YEAR(2) TO MONTH, R BINARY_DOUBLE, NOTE NVARCHAR2(20), J JSON)",
        ],
    )
    .await;
    let typed = OracleSink::new(OracleSinkConfig::new(conn.clone(), "TYPED"))
        .await
        .unwrap();
    typed
        .write_batch(&[json!({
            "ID": "123456789012345678901234567890", "AMT": "12345678901234567.25",
            "TS": "2024-01-02T03:04:05.5", "TSZ": "2024-01-02T03:04:05+05:30",
            "D": "2024-01-02T00:00:00", "BIN": "AQI=", "B": "/w==", "IDS": "P1DT2H3M4.5S",
            "IYM": "P1Y2M", "R": 2.5, "NOTE": "héllo", "J": {"k": [1, 2]}
        })])
        .await
        .expect("typed write");
    let row = common::query_strings(
        &conn,
        "SELECT TO_CHAR(ID) || '|' || TO_CHAR(AMT) || '|' || TO_CHAR(TS, 'YYYY-MM-DD HH24:MI:SS.FF1') \
         || '|' || TO_CHAR(TSZ, 'TZH:TZM') || '|' || RAWTOHEX(BIN) || '|' || TO_CHAR(IDS) || '|' || \
         TO_CHAR(IYM) || '|' || NOTE || '|' || JSON_SERIALIZE(J) FROM TYPED",
    )
    .await;
    assert_eq!(
        row[0].as_deref().unwrap(),
        "123456789012345678901234567890|12345678901234567.25|2024-01-02 03:04:05.5|+05:30|0102|\
         +01 02:03:04.500000|+01-02|héllo|{\"k\":[1,2]}"
    );

    // Per-row DLQ outcomes: a server rejection and a client-side encoding error.
    common::exec(
        &conn,
        &["CREATE TABLE NARROW (ID NUMBER PRIMARY KEY, CODE VARCHAR2(3))"],
    )
    .await;
    let narrow = OracleSink::new(OracleSinkConfig::new(conn.clone(), "NARROW"))
        .await
        .unwrap();
    let outcomes = narrow
        .write_batch_partial(&[
            json!({"ID": 1, "CODE": "ok"}),
            json!({"ID": 2, "CODE": "far too long"}),
            json!({"ID": "not-a-number", "CODE": "x"}),
            json!({"ID": 4, "CODE": "ok"}),
        ])
        .await
        .expect("partial");
    assert!(outcomes[0].is_ok() && outcomes[3].is_ok(), "{outcomes:?}");
    assert!(
        outcomes[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("ORA-12899")
    );
    assert!(
        outcomes[2]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("not a number")
    );
    assert_eq!(count(&conn, "NARROW").await, 2);
    let err = narrow
        .write_batch(&[json!({"ID": 9, "CODE": "far too long"})])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("ORA-12899"), "{err}");
    assert_eq!(
        count(&conn, "NARROW").await,
        2,
        "a failed page commits nothing"
    );

    // Upsert + delete via MERGE, on an auto-created keyed table.
    let up = OracleSink::new(keyed(&conn, "ITEMS", WriteMode::Upsert))
        .await
        .unwrap();
    assert!(up.dedups_by_key());
    up.write_batch(&[json!({"ID": 1, "V": "a"}), json!({"ID": 2, "V": "b"})])
        .await
        .unwrap();
    up.write_batch(&[json!({"ID": 1, "V": "a2"}), json!({"ID": 2, "__op": "d"})])
        .await
        .unwrap();
    let vals = common::query_strings(&conn, "SELECT TO_CHAR(ID) || V FROM ITEMS ORDER BY ID").await;
    assert_eq!(vals, vec![Some("1a2".into())]);
    let outcomes = up
        .write_batch_partial(&[json!({"ID": 3, "V": "c"}), json!({"V": "no key"})])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok() && outcomes[1].is_err());
    assert!(up.write_batch(&[json!({"V": "no key"})]).await.is_err());
    let del = OracleSink::new(keyed(&conn, "ITEMS", WriteMode::Delete))
        .await
        .unwrap();
    del.write_batch(&[json!({"ID": 3})]).await.unwrap();
    assert_eq!(count(&conn, "ITEMS").await, 1);

    // Exactly-once: data + watermark commit together; replays are detectable.
    let eo = OracleSink::new(keyed(&conn, "EO_T", WriteMode::Upsert))
        .await
        .unwrap();
    assert!(eo.supports_idempotent_writes());
    assert_eq!(eo.last_committed_token("pipe::row").await.unwrap(), None);
    let token = format!("{}#{{\"offset\":7}}", "0".repeat(20));
    eo.write_batch_idempotent(&[json!({"ID": 1, "V": "x"})], "pipe::row", &token)
        .await
        .unwrap();
    assert_eq!(
        eo.last_committed_token("pipe::row").await.unwrap(),
        Some(token.clone())
    );
    eo.write_batch_idempotent(&[], "pipe::row", "00000000000000000002")
        .await
        .unwrap();
    assert_eq!(
        eo.last_committed_token("pipe::row")
            .await
            .unwrap()
            .as_deref(),
        Some("00000000000000000002")
    );
    let eo_append = OracleSink::new(OracleSinkConfig::new(conn.clone(), "EO_A"))
        .await
        .unwrap();
    eo_append
        .write_batch_idempotent(&[json!({"ID": 1})], "pipe::a", "00000000000000000001")
        .await
        .unwrap();
    assert_eq!(count(&conn, "EO_A").await, 1);

    // Overwrite: first run renames staging into place; later runs swap atomically.
    let ow_cfg = OracleSinkConfig {
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..Default::default()
        },
        ..OracleSinkConfig::new(conn.clone(), "SNAP")
    };
    let ow = OracleSink::new(ow_cfg.clone()).await.unwrap();
    assert!(ow.is_overwrite());
    ow.begin_overwrite().await.unwrap();
    ow.write_batch(&[json!({"ID": 1}), json!({"ID": 2})])
        .await
        .unwrap();
    ow.commit_overwrite().await.unwrap();
    assert_eq!(count(&conn, "SNAP").await, 2);
    let ow = OracleSink::new(ow_cfg.clone()).await.unwrap();
    ow.begin_overwrite().await.unwrap();
    ow.write_batch(&[json!({"ID": 9})]).await.unwrap();
    assert_eq!(
        count(&conn, "SNAP").await,
        2,
        "target untouched until commit"
    );
    ow.commit_overwrite().await.unwrap();
    let ids = common::query_strings(&conn, "SELECT TO_CHAR(ID) FROM SNAP").await;
    assert_eq!(ids, vec![Some("9".into())]);
    let ow = OracleSink::new(ow_cfg.clone()).await.unwrap();
    ow.begin_overwrite().await.unwrap();
    ow.write_batch(&[json!({"ID": 5})]).await.unwrap();
    ow.abort_overwrite().await.unwrap();
    assert_eq!(
        count(&conn, "SNAP").await,
        1,
        "abort leaves the target intact"
    );
    let missing = OracleSink::new(OracleSinkConfig {
        create_table: false,
        ..OracleSinkConfig {
            table: "NOPE_OW".into(),
            ..ow_cfg.clone()
        }
    })
    .await
    .unwrap();
    assert!(missing.begin_overwrite().await.is_err());
    let empty_first = OracleSink::new(OracleSinkConfig {
        table: "EMPTY_OW".into(),
        ..ow_cfg.clone()
    })
    .await
    .unwrap();
    empty_first.begin_overwrite().await.unwrap();
    empty_first.commit_overwrite().await.unwrap();

    // An overwrite of a table other tables reference is refused before any
    // row is staged: the swap's DELETE would cascade into the child table.
    common::exec(
        &conn,
        &[
            "CREATE TABLE FK_PARENT (ID NUMBER(19) PRIMARY KEY)",
            "CREATE TABLE FK_CHILD (ID NUMBER(19) PRIMARY KEY, PID NUMBER(19) \
             REFERENCES FK_PARENT (ID) ON DELETE CASCADE)",
            "INSERT INTO FK_PARENT (ID) VALUES (1)",
            "INSERT INTO FK_CHILD (ID, PID) VALUES (10, 1)",
        ],
    )
    .await;
    let referenced = OracleSink::new(OracleSinkConfig {
        table: "FK_PARENT".into(),
        ..ow_cfg.clone()
    })
    .await
    .unwrap();
    let err = referenced.begin_overwrite().await.unwrap_err().to_string();
    assert!(
        err.contains("referenced by a foreign key") && err.contains("FK_CHILD"),
        "{err}"
    );
    // A foreign key added after staging is caught at the swap.
    common::exec(
        &conn,
        &[
            "CREATE TABLE FK_LATE (ID NUMBER(19) PRIMARY KEY)",
            "INSERT INTO FK_LATE (ID) VALUES (1)",
        ],
    )
    .await;
    let late = OracleSink::new(OracleSinkConfig {
        table: "FK_LATE".into(),
        ..ow_cfg.clone()
    })
    .await
    .unwrap();
    late.begin_overwrite().await.unwrap();
    late.write_batch(&[json!({"ID": 2})]).await.unwrap();
    common::exec(
        &conn,
        &[
            "CREATE TABLE FK_LATE_CHILD (ID NUMBER(19), PID NUMBER(19) \
             REFERENCES FK_LATE (ID) ON DELETE SET NULL)",
            "INSERT INTO FK_LATE_CHILD (ID, PID) VALUES (1, 1)",
        ],
    )
    .await;
    let err = late.commit_overwrite().await.unwrap_err().to_string();
    assert!(err.contains("FK_LATE_CHILD"), "{err}");
    late.abort_overwrite().await.unwrap();
    assert_eq!(count(&conn, "FK_CHILD").await, 1, "no cascade");
    let pids = common::query_strings(&conn, "SELECT TO_CHAR(PID) FROM FK_LATE_CHILD").await;
    assert_eq!(pids, vec![Some("1".into())], "no SET NULL");
    // A self-reference is not a refusal: the swap replaces every row at once.
    common::exec(
        &conn,
        &[
            "CREATE TABLE FK_SELF (ID NUMBER(19) PRIMARY KEY, PARENT NUMBER(19) \
             REFERENCES FK_SELF (ID))",
        ],
    )
    .await;
    let selfref = OracleSink::new(OracleSinkConfig {
        table: "FK_SELF".into(),
        ..ow_cfg.clone()
    })
    .await
    .unwrap();
    selfref.begin_overwrite().await.unwrap();
    selfref.abort_overwrite().await.unwrap();
    // An INITIALLY DEFERRED NO ACTION key is checked at the swap's commit
    // (#934): a refresh that keeps the referenced key succeeds; one that drops
    // it fails and leaves the old rows.
    common::exec(
        &conn,
        &[
            "CREATE TABLE FK_DEF (ID NUMBER(19) PRIMARY KEY)",
            "INSERT INTO FK_DEF (ID) VALUES (1)",
            "CREATE TABLE FK_DEF_CHILD (ID NUMBER(19), PID NUMBER(19) \
             REFERENCES FK_DEF (ID) DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO FK_DEF_CHILD (ID, PID) VALUES (1, 1)",
        ],
    )
    .await;
    let deferred = || async {
        OracleSink::new(OracleSinkConfig {
            table: "FK_DEF".into(),
            ..ow_cfg.clone()
        })
        .await
        .unwrap()
    };
    let keep = deferred().await;
    keep.begin_overwrite().await.unwrap();
    keep.write_batch(&[json!({"ID": 1}), json!({"ID": 2})])
        .await
        .unwrap();
    keep.commit_overwrite().await.unwrap();
    assert_eq!(count(&conn, "FK_DEF").await, 2);
    let drop_key = deferred().await;
    drop_key.begin_overwrite().await.unwrap();
    drop_key.write_batch(&[json!({"ID": 3})]).await.unwrap();
    assert!(drop_key.commit_overwrite().await.is_err());
    drop_key.abort_overwrite().await.unwrap();
    assert_eq!(count(&conn, "FK_DEF").await, 2, "the swap rolled back");
    assert_eq!(count(&conn, "FK_DEF_CHILD").await, 1);

    // Schema drift: live schema, add / widen / relax.
    common::exec(
        &conn,
        &["CREATE TABLE DRIFT (ID NUMBER(19) NOT NULL, QTY NUMBER(19) NOT NULL)"],
    )
    .await;
    let drift = OracleSink::new(OracleSinkConfig::new(conn.clone(), "DRIFT"))
        .await
        .unwrap();
    assert!(drift.supports_schema_evolution());
    let schema = drift.current_schema().await.unwrap().unwrap();
    assert_eq!(schema["properties"]["QTY"]["type"], "integer");
    drift
        .evolve_schema(&SchemaEvolution {
            additions: vec![ColumnChange {
                name: "NOTE".into(),
                from: None,
                to: json!({"type": "string"}),
            }],
            widenings: vec![ColumnChange {
                name: "QTY".into(),
                from: Some(json!({"type": "integer"})),
                to: json!({"type": "number"}),
            }],
            relax_nullability: vec!["QTY".into()],
        })
        .await
        .unwrap();
    drift
        .evolve_schema(&SchemaEvolution {
            additions: vec![ColumnChange {
                name: "NOTE".into(),
                from: None,
                to: json!({"type": "string"}),
            }],
            widenings: vec![],
            relax_nullability: vec!["QTY".into()],
        })
        .await
        .expect("evolution is idempotent");
    let schema = drift.current_schema().await.unwrap().unwrap();
    assert_eq!(
        schema["properties"]["QTY"]["type"],
        json!(["number", "null"])
    );
    assert_eq!(
        schema["properties"]["NOTE"]["type"],
        json!(["string", "null"])
    );
    drift
        .write_batch(&[json!({"ID": 1, "QTY": 1.25, "NOTE": "n"})])
        .await
        .unwrap();
    let absent = OracleSink::new(OracleSinkConfig::new(conn.clone(), "NOT_THERE"))
        .await
        .unwrap();
    assert_eq!(absent.current_schema().await.unwrap(), None);

    // Upper-cased identifiers + json_column mode.
    let json_cfg = OracleSinkConfig {
        identifier_case: IdentifierCase::Upper,
        column_mapping: OracleColumnMapping::JsonColumn {
            column: "payload".into(),
        },
        ..OracleSinkConfig::new(conn.clone(), "raw_events")
    };
    let js = OracleSink::new(json_cfg).await.unwrap();
    js.write_batch(&[json!({"a": 1}), json!({"b": [true]})])
        .await
        .unwrap();
    let docs = common::query_strings(&conn, "SELECT PAYLOAD FROM RAW_EVENTS ORDER BY ID").await;
    assert_eq!(
        docs,
        vec![Some("{\"a\":1}".into()), Some("{\"b\":[true]}".into())]
    );
    // No per-field columns: drift has no schema to compare, so `ignore`
    // cannot strip a record to `{}`.
    assert_eq!(js.current_schema().await.unwrap(), None);
    assert!(!js.supports_schema_evolution());
    assert_eq!(
        js.capabilities().schema_report(),
        faucet_core::SchemaReport::Schemaless
    );
    let upper = OracleSink::new(OracleSinkConfig {
        identifier_case: IdentifierCase::Upper,
        column_mapping: OracleColumnMapping::AutoColumns {
            on_unknown_field: OnUnknownField::Error,
        },
        ..OracleSinkConfig::new(conn.clone(), "narrow")
    })
    .await
    .unwrap();
    upper
        .write_batch(&[json!({"id": 10, "code": "u"})])
        .await
        .unwrap();
    assert_eq!(
        upper.column_matching(),
        faucet_core::ColumnMatching::UpperFold
    );
    assert!(
        upper
            .write_batch(&[json!({"id": 11, "zzz": 1})])
            .await
            .is_err()
    );

    // create_table: false fails with a typed error naming the fix.
    let strict = OracleSink::new(OracleSinkConfig {
        create_table: false,
        ..OracleSinkConfig::new(conn.clone(), "ABSENT")
    })
    .await
    .unwrap();
    let err = strict.write_batch(&[json!({"ID": 1})]).await.unwrap_err();
    assert!(err.to_string().contains("create_table"), "{err}");
    let report = strict
        .check(&faucet_core::check::CheckContext::default())
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 1, "{report:?}");
    let report = sink
        .check(&faucet_core::check::CheckContext::default())
        .await
        .unwrap();
    assert_eq!(report.failed_count(), 0, "{report:?}");
}

/// SQL-16: an integral first page creates an unconstrained `NUMBER`, so a later
/// fraction is stored exactly. SQL-17: lower-case keys and a lower-case `table`
/// reach a table created with unquoted DDL, and a page whose keys match no
/// column fails instead of reporting rows written.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_sink_keeps_fractions_and_finds_unquoted_tables() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };

    let sink = OracleSink::new(OracleSinkConfig::new(conn.clone(), "PRICES"))
        .await
        .expect("sink");
    sink.write_batch(&[json!({"ID": 1, "AMOUNT": 10})])
        .await
        .expect("integral page");
    sink.write_batch(&[json!({"ID": 2, "AMOUNT": 99.95})])
        .await
        .expect("fractional page");
    let amounts =
        common::query_strings(&conn, "SELECT TO_CHAR(AMOUNT) FROM PRICES ORDER BY ID").await;
    assert_eq!(amounts, vec![Some("10".into()), Some("99.95".into())]);

    common::exec(
        &conn,
        &["CREATE TABLE ORDERS (ID NUMBER PRIMARY KEY, NAME VARCHAR2(20))"],
    )
    .await;
    let lower = OracleSink::new(OracleSinkConfig::new(conn.clone(), "orders"))
        .await
        .expect("sink");
    assert_eq!(
        lower
            .write_batch(&[json!({"id": 1, "name": "a"}), json!({"id": 2})])
            .await
            .expect("lower-case keys"),
        2
    );
    assert_eq!(count(&conn, "ORDERS").await, 2);
    let shadow = common::query_strings(
        &conn,
        "SELECT TO_CHAR(COUNT(*)) FROM USER_TABLES WHERE TABLE_NAME = 'orders'",
    )
    .await;
    assert_eq!(shadow, vec![Some("0".into())], "no lower-case shadow table");

    let mut upsert = OracleSinkConfig::new(conn.clone(), "orders");
    upsert.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["id".into()],
        delete_marker: None,
        rollback: None,
    };
    let upsert = OracleSink::new(upsert).await.expect("upsert sink");
    upsert
        .write_batch(&[json!({"id": 2, "name": "b"})])
        .await
        .expect("keyed lower-case write");
    let names = common::query_strings(&conn, "SELECT NAME FROM ORDERS ORDER BY ID").await;
    assert_eq!(names, vec![Some("a".into()), Some("b".into())]);

    let err = lower
        .write_batch(&[json!({"nothing": 1})])
        .await
        .expect_err("no matching column");
    assert!(err.to_string().contains("match a column"), "{err}");
    assert_eq!(count(&conn, "ORDERS").await, 2);
}

/// SQL-10: an upsert leaves a column a record does not carry untouched (the
/// partial images oracle-cdc emits under PK-only supplemental logging); an
/// explicit `null` still clears it.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_upsert_keeps_columns_a_record_does_not_carry() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    common::exec(
        &conn,
        &[
            "CREATE TABLE PARTIAL (ID NUMBER PRIMARY KEY, A VARCHAR2(20), B VARCHAR2(20))",
            "INSERT INTO PARTIAL VALUES (1, 'a1', 'b1')",
            "INSERT INTO PARTIAL VALUES (2, 'a2', 'b2')",
        ],
    )
    .await;
    let mut cfg = OracleSinkConfig::new(conn.clone(), "PARTIAL");
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["ID".into()],
        delete_marker: None,
        rollback: None,
    };
    let sink = OracleSink::new(cfg).await.expect("upsert sink");
    sink.write_batch(&[
        json!({"ID": 1, "A": "a1-new"}),
        json!({"ID": 2, "A": "a2-new", "B": null}),
        json!({"ID": 3, "B": "b3"}),
    ])
    .await
    .expect("upsert");
    let rows = common::query_strings(
        &conn,
        "SELECT TO_CHAR(ID) || ':' || NVL(A, '-') || ':' || NVL(B, '-') FROM PARTIAL ORDER BY ID",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            Some("1:a1-new:b1".into()),
            Some("2:a2-new:-".into()),
            Some("3:-:b3".into()),
        ]
    );
}

/// #862 M-048 / M-049 / M-050: overwrite of identity, DEFAULT and
/// `json_column` tables, offset timestamps, composite text keys, and the
/// drift baseline of the sink's own CLOB columns, against a live server.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_review_862_overwrite_and_drift_paths() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    let overwrite = |table: &str| OracleSinkConfig {
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..Default::default()
        },
        ..OracleSinkConfig::new(conn.clone(), table)
    };
    async fn run(cfg: &OracleSinkConfig, page: &[serde_json::Value]) {
        let sink = OracleSink::new(cfg.clone()).await.unwrap();
        sink.begin_overwrite().await.unwrap();
        sink.write_batch(page).await.unwrap();
        OracleSink::new(cfg.clone())
            .await
            .unwrap()
            .commit_overwrite()
            .await
            .unwrap();
    }

    // json_column overwrite, twice (the sink-created table has a BY DEFAULT
    // identity ID).
    let mut json_cfg = overwrite("JDOCS");
    json_cfg.column_mapping = OracleColumnMapping::JsonColumn {
        column: "DOC".into(),
    };
    run(&json_cfg, &[json!({"a": 1}), json!({"a": 2})]).await;
    run(&json_cfg, &[json!({"a": 3})]).await;
    assert_eq!(count(&conn, "JDOCS").await, 1);

    // GENERATED ALWAYS and BY DEFAULT identities, and a DEFAULT column.
    common::exec(
        &conn,
        &[
            "CREATE TABLE ALWAYS_ID (ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
             NAME VARCHAR2(20) NOT NULL, STATUS VARCHAR2(10) DEFAULT 'new' NOT NULL)",
            "CREATE TABLE DEFAULT_ID (ID NUMBER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, \
             NAME VARCHAR2(20))",
            "INSERT INTO ALWAYS_ID (NAME) VALUES ('old')",
            "INSERT INTO DEFAULT_ID (NAME) VALUES ('old')",
        ],
    )
    .await;
    run(
        &overwrite("ALWAYS_ID"),
        &[json!({"NAME": "a"}), json!({"NAME": "b"})],
    )
    .await;
    assert_eq!(
        common::query_strings(
            &conn,
            "SELECT NAME || '/' || STATUS FROM ALWAYS_ID ORDER BY NAME"
        )
        .await,
        vec![Some("a/new".into()), Some("b/new".into())]
    );
    assert_eq!(
        common::query_strings(
            &conn,
            "SELECT TO_CHAR(COUNT(*)) FROM ALWAYS_ID WHERE ID IS NULL"
        )
        .await,
        vec![Some("0".into())],
        "the target generated every ALWAYS identity"
    );
    run(
        &overwrite("DEFAULT_ID"),
        &[
            json!({"ID": 100, "NAME": "kept"}),
            json!({"NAME": "generated"}),
        ],
    )
    .await;
    assert_eq!(
        common::query_strings(&conn, "SELECT NAME FROM DEFAULT_ID WHERE ID = 100").await,
        vec![Some("kept".into())]
    );
    assert_eq!(
        common::query_strings(
            &conn,
            "SELECT NAME FROM DEFAULT_ID WHERE ID IS NOT NULL AND ID <> 100"
        )
        .await,
        vec![Some("generated".into())]
    );

    // Offset timestamps land as UTC wall time in DATE / TIMESTAMP columns.
    common::exec(
        &conn,
        &["CREATE TABLE TS_T (ID NUMBER, D DATE, T TIMESTAMP)"],
    )
    .await;
    OracleSink::new(OracleSinkConfig::new(conn.clone(), "TS_T"))
        .await
        .unwrap()
        .write_batch(&[json!({
            "ID": 1,
            "D": "2024-01-02T03:04:05+05:30",
            "T": "2024-01-02T03:04:05.250-08:00"
        })])
        .await
        .unwrap();
    assert_eq!(
        common::query_strings(
            &conn,
            "SELECT TO_CHAR(D, 'YYYY-MM-DD HH24:MI:SS') || ' ' || \
             TO_CHAR(T, 'YYYY-MM-DD HH24:MI:SS.FF3') FROM TS_T"
        )
        .await,
        vec![Some("2024-01-01 21:34:05 2024-01-02 11:04:05.250".into())]
    );

    // A composite text key auto-creates within the index limit.
    let mut composite = OracleSinkConfig::new(conn.clone(), "CK");
    composite.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["A".into(), "B".into()],
        delete_marker: None,
        rollback: None,
    };
    let sink = OracleSink::new(composite).await.unwrap();
    sink.write_batch(&[json!({"A": "x", "B": "y", "V": 1})])
        .await
        .unwrap();
    sink.write_batch(&[json!({"A": "x", "B": "y", "V": 2})])
        .await
        .unwrap();
    assert_eq!(
        common::query_strings(&conn, "SELECT TO_CHAR(V) FROM CK").await,
        vec![Some("2".into())]
    );

    // The sink's own CLOB column accepts nested values on the next run.
    let sink = OracleSink::new(OracleSinkConfig::new(conn.clone(), "NESTED"))
        .await
        .unwrap();
    sink.write_batch(&[json!({"ID": 1, "META": {"a": 1}})])
        .await
        .unwrap();
    let dest = OracleSink::new(OracleSinkConfig::new(conn.clone(), "NESTED"))
        .await
        .unwrap()
        .current_schema()
        .await
        .unwrap()
        .unwrap();
    let page = faucet_core::schema::infer_schema(&[json!({"ID": 2, "META": {"b": [1]}})]);
    let diff = faucet_core::drift::diff_schema(&dest, &page, true);
    assert!(diff.incompatible.is_empty(), "{diff:?}");
}

/// Two overwrite runs of one table at once: each run's begin, writer and
/// commit instances share its run token, so neither begin drops the other's
/// staging and neither commit swaps in the other's rows. A tokened begin
/// also drops the untokened staging and staging a crashed run abandoned.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_concurrent_overwrite_runs_keep_their_own_rows() {
    use faucet_core::idempotency::new_overwrite_run_token;
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    let abandoned = "\"RUNS__faucet_ovw_10000000aaaaaa\"";
    common::exec(
        &conn,
        &[
            "CREATE TABLE RUNS (ID NUMBER, NAME VARCHAR2(20))",
            "INSERT INTO RUNS VALUES (0, 'old')",
            "CREATE TABLE \"RUNS__faucet_ovw\" (ID NUMBER, NAME VARCHAR2(20))",
            &format!("CREATE TABLE {abandoned} (ID NUMBER, NAME VARCHAR2(20))"),
        ],
    )
    .await;
    let cfg = OracleSinkConfig {
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..Default::default()
        },
        ..OracleSinkConfig::new(conn.clone(), "RUNS")
    };
    let sink = |token: String| {
        let cfg = cfg.clone();
        async move {
            OracleSink::new(cfg)
                .await
                .unwrap()
                .with_overwrite_run(&token)
                .unwrap()
        }
    };
    let staging_count = |conn: OracleConnectionConfig| async move {
        common::query_strings(
            &conn,
            "SELECT TO_CHAR(COUNT(*)) FROM USER_TABLES WHERE TABLE_NAME LIKE 'RUNS\\_\\_faucet\\_ovw%' ESCAPE '\\'",
        )
        .await[0]
            .clone()
            .unwrap()
    };
    let (a, b) = (new_overwrite_run_token(), new_overwrite_run_token());
    sink(a.clone()).await.begin_overwrite().await.unwrap();
    sink(b.clone()).await.begin_overwrite().await.unwrap();
    // Only the two live runs' staging is left.
    assert_eq!(staging_count(conn.clone()).await, "2");
    let (wa, wb) = (sink(a.clone()).await, sink(b.clone()).await);
    wa.write_batch(&[
        json!({"ID": 1, "NAME": "a1"}),
        json!({"ID": 2, "NAME": "a2"}),
    ])
    .await
    .unwrap();
    wb.write_batch(&[json!({"ID": 3, "NAME": "b1"})])
        .await
        .unwrap();
    sink(a.clone()).await.commit_overwrite().await.unwrap();
    assert_eq!(
        common::query_strings(&conn, "SELECT NAME FROM RUNS ORDER BY ID").await,
        vec![Some("a1".into()), Some("a2".into())]
    );
    sink(b.clone()).await.commit_overwrite().await.unwrap();
    assert_eq!(
        common::query_strings(&conn, "SELECT NAME FROM RUNS ORDER BY ID").await,
        vec![Some("b1".into())]
    );
    assert_eq!(staging_count(conn.clone()).await, "0");
}

/// A keyed per-row page fails only the row whose value cannot be bound; a
/// chunk dropped under `on_unknown_field: drop` is reported skipped, not
/// written; a JSON column keeps a string that looks like JSON a string.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_per_row_failures_skips_and_json_strings() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    common::exec(
        &conn,
        &[
            "CREATE TABLE BINKEYED (ID NUMBER PRIMARY KEY, R RAW(16))",
            "CREATE TABLE DROPS (ID NUMBER)",
            "CREATE TABLE JDOCS (ID NUMBER, J JSON)",
        ],
    )
    .await;

    let mut cfg = OracleSinkConfig::new(conn.clone(), "BINKEYED");
    cfg.write = WriteSpec {
        write_mode: WriteMode::Upsert,
        key: vec!["ID".into()],
        delete_marker: None,
        rollback: None,
    };
    let sink = OracleSink::new(cfg).await.expect("upsert sink");
    let outcomes = sink
        .write_batch_partial(&[
            json!({"ID": 1, "R": "AQI="}),
            json!({"ID": 2, "R": "%% not binary %%"}),
            json!({"ID": 3, "R": "AQI="}),
        ])
        .await
        .expect("per-row outcomes");
    assert!(outcomes[0].is_ok() && outcomes[2].is_ok(), "{outcomes:?}");
    let err = outcomes[1].as_ref().unwrap_err().to_string();
    assert!(err.contains("base64"), "{err}");
    assert_eq!(count(&conn, "BINKEYED").await, 2);

    let mut cfg = OracleSinkConfig::new(conn.clone(), "DROPS");
    cfg.column_mapping = OracleColumnMapping::AutoColumns {
        on_unknown_field: OnUnknownField::Drop,
    };
    cfg.batch_size = 1;
    let sink = OracleSink::new(cfg).await.expect("append sink");
    let report = sink
        .write_batch_reported(&[json!({"ID": 4}), json!({"ZZ": 1})])
        .await
        .expect("report");
    assert_eq!((report.accepted, report.skipped), (1, 1), "{report:?}");
    assert_eq!(count(&conn, "DROPS").await, 1);

    let sink = OracleSink::new(OracleSinkConfig::new(conn.clone(), "JDOCS"))
        .await
        .expect("json sink");
    sink.write_batch(&[
        json!({"ID": 1, "J": "42"}),
        json!({"ID": 2, "J": "{\"a\":1}"}),
    ])
    .await
    .expect("json write");
    let rows =
        common::query_strings(&conn, "SELECT JSON_SERIALIZE(J) FROM JDOCS ORDER BY ID").await;
    assert_eq!(rows, vec![Some("\"42\"".into()), Some("{\"a\":1}".into())]);
}

/// R321: the watermark key is qualified by destination; a legacy row under the
/// bare scope is adopted, refused or ignored per `plan_adoption`.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_legacy_watermark_is_adopted_refused_or_ignored() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    common::exec(&conn, &["CREATE TABLE LW (ID NUMBER, V VARCHAR2(20))"]).await;
    let sink = OracleSink::new(OracleSinkConfig::new(conn.clone(), "LW"))
        .await
        .expect("sink");
    // Creates the watermark table.
    sink.last_committed_token("warm").await.expect("warm");
    faucet_conformance::assert_legacy_watermark_adoption(&sink, |scope, token| {
        let conn = conn.clone();
        async move {
            let insert = format!(
                "INSERT INTO \"{}\" (\"{}\", \"{}\", \"updated_at\") VALUES ('{}', '{}', SYSTIMESTAMP)",
                faucet_core::idempotency::COMMIT_TOKEN_TABLE,
                faucet_core::idempotency::COMMIT_TOKEN_SCOPE_COL,
                faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
                scope.replace('\'', "''"),
                token.replace('\'', "''"),
            );
            common::exec(&conn, &[insert.as_str()]).await;
        }
    })
    .await;
}

/// p3-L14: an overwrite run of a long-named table stages under a bounded name
/// (the unbounded `<table>__faucet_ovw_<token>` exceeds 128 bytes and the
/// database refuses it); the swap completes and no staging is left behind.
#[tokio::test(flavor = "multi_thread")]
async fn oracle_overwrite_of_a_long_table_name_uses_a_bounded_staging_name() {
    let Some((_container, conn)) = common::start_oracle().await else {
        return;
    };
    let table = format!("LONG_{}", "X".repeat(110));
    common::exec(
        &conn,
        &[format!("CREATE TABLE {table} (ID NUMBER)").as_str()],
    )
    .await;
    common::exec(&conn, &[format!("INSERT INTO {table} VALUES (7)").as_str()]).await;
    let cfg = OracleSinkConfig {
        write: WriteSpec {
            write_mode: WriteMode::Overwrite,
            ..Default::default()
        },
        ..OracleSinkConfig::new(conn.clone(), &table)
    };
    let token = faucet_core::idempotency::new_overwrite_run_token();
    let sink = OracleSink::new(cfg)
        .await
        .unwrap()
        .with_overwrite_run(&token)
        .unwrap();
    sink.begin_overwrite().await.expect("begin");
    sink.write_batch(&[json!({"ID": 1}), json!({"ID": 2})])
        .await
        .expect("write");
    assert_eq!(count(&conn, &table).await, 1, "untouched until commit");
    sink.commit_overwrite().await.expect("commit");
    assert_eq!(count(&conn, &table).await, 2);
    let left = common::query_strings(
        &conn,
        "SELECT TO_CHAR(COUNT(*)) FROM USER_TABLES WHERE LOWER(TABLE_NAME) LIKE '%faucet_ovw%'",
    )
    .await;
    assert_eq!(left[0].as_deref(), Some("0"), "no staging is left behind");
}
