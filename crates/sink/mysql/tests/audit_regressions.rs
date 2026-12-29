//! Regressions for the #789 MySQL sink findings, against one MySQL container.
//! Requires Docker.

#![allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
use faucet_core::rollback::{RollbackMode, RollbackOptions, RollbackWriteSpec};
use faucet_core::{ColumnChange, SchemaEvolution, Sink, WriteMode, WriteSpec};
use faucet_sink_mysql::{MysqlColumnMapping, MysqlSink, MysqlSinkConfig};
use serde_json::json;
use sqlx::Row;
use testcontainers::ContainerAsync;
use testcontainers_modules::mysql::Mysql;

async fn start_mysql() -> (ContainerAsync<Mysql>, String) {
    let container = faucet_conformance::containers::start(Mysql::default).await;
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");
    (container, format!("mysql://root@127.0.0.1:{port}/test"))
}

async fn exec(pool: &sqlx::MySqlPool, sql: &str) {
    sqlx::raw_sql(sql).execute(pool).await.expect(sql);
}

async fn texts(pool: &sqlx::MySqlPool, sql: &str) -> Vec<String> {
    sqlx::query(sql)
        .fetch_all(pool)
        .await
        .expect(sql)
        .iter()
        .map(|r| r.get::<String, _>(0))
        .collect()
}

fn config(url: &str, table: &str, mode: WriteMode, key: &[&str]) -> MysqlSinkConfig {
    let mut c = MysqlSinkConfig::new(url, table).column_mapping(MysqlColumnMapping::AutoMap);
    c.write = WriteSpec {
        write_mode: mode,
        key: key.iter().map(|s| s.to_string()).collect(),
        delete_marker: None,
        rollback: None,
    };
    c
}

fn journaled(mut c: MysqlSinkConfig, run: &str, keep_previous: bool) -> MysqlSinkConfig {
    c.write.rollback = Some(RollbackWriteSpec {
        run_id: run.into(),
        run_id_column: "_faucet_run_id".into(),
        journal: true,
        keep_previous,
    });
    c
}

fn force(mode: RollbackMode) -> RollbackOptions {
    RollbackOptions {
        run_id_column: "_faucet_run_id".into(),
        mode,
        force: true,
        dry_run: false,
        later_runs: false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_audit_regressions() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool");

    // SQL-74 first, while no journal table exists: a keyed page that fails
    // part-way leaves nothing behind, because the journal DDL no longer
    // commits the write transaction.
    exec(
        &pool,
        "CREATE TABLE acct (id INT PRIMARY KEY, name VARCHAR(20), note VARCHAR(20) NOT NULL DEFAULT '', \
         _faucet_run_id VARCHAR(64))",
    )
    .await;
    let sink = MysqlSink::new(journaled(
        config(&url, "acct", WriteMode::Upsert, &["id"]),
        "r1",
        false,
    ))
    .await
    .unwrap();
    let err = sink
        .write_batch(&[
            json!({"id": 1, "name": "a", "_faucet_run_id": "r1"}),
            json!({"id": 2, "note": null, "_faucet_run_id": "r1"}),
        ])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("MySQL insert failed"), "{err}");
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM acct")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "the failed page left no rows");
    let journal: i64 = sqlx::query_scalar("SELECT count(*) FROM _faucet_run_journal")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(journal, 0, "nor journal rows");

    // SQL-75 + SQL-107: rollback restores binary, BIT and DECIMAL exactly and
    // leaves generated columns to the table.
    exec(
        &pool,
        "CREATE TABLE typed (id INT PRIMARY KEY, b VARBINARY(8), f BIT(8), \
         d DECIMAL(40,20), g INT AS (id * 2) STORED, _faucet_run_id VARCHAR(64))",
    )
    .await;
    exec(
        &pool,
        "INSERT INTO typed (id, b, f, d, _faucet_run_id) VALUES \
         (1, X'00FF10', b'10100101', 12345678901234567890.12345678901234567890, 'r0')",
    )
    .await;
    let sink = MysqlSink::new(journaled(
        config(&url, "typed", WriteMode::Upsert, &["id"]),
        "r2",
        false,
    ))
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, "b": "AQ==", "f": 1, "d": "1.5", "_faucet_run_id": "r2"})])
        .await
        .unwrap();
    let out = sink
        .rollback_run("r2", &force(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied);
    let row = sqlx::query(
        "SELECT HEX(b), CAST(f AS UNSIGNED), CAST(d AS CHAR), g, _faucet_run_id FROM typed",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "00FF10");
    assert_eq!(row.get::<u64, _>(1), 0b1010_0101);
    assert_eq!(
        row.get::<String, _>(2),
        "12345678901234567890.12345678901234567890"
    );
    assert_eq!(row.get::<i32, _>(3), 2);
    assert_eq!(row.get::<String, _>(4), "r0");

    // SQL-50: fields match columns ignoring case; a record matching none fails.
    exec(&pool, "CREATE TABLE ev (userId INT, kind VARCHAR(10))").await;
    let sink = MysqlSink::new(config(&url, "ev", WriteMode::Append, &[]))
        .await
        .unwrap();
    sink.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Sink,
            "p",
            "r",
            "mysql",
        ),
    ));
    let err = sink
        .write_batch(&[json!({"user_id": 1})])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("record 0 has no field matching"),
        "{err}"
    );
    let outcomes = sink
        .write_batch_partial(&[json!({"userid": 7, "KIND": "k"}), json!({"nope": 1})])
        .await
        .unwrap();
    assert!(outcomes[0].is_ok() && outcomes[1].is_err());
    assert_eq!(
        texts(&pool, "SELECT CONCAT(userId, kind) FROM ev").await,
        vec!["7k"]
    );

    // SQL-73: BIGINT UNSIGNED above i64::MAX binds exactly.
    exec(&pool, "CREATE TABLE big (id BIGINT UNSIGNED PRIMARY KEY)").await;
    let sink = MysqlSink::new(config(&url, "big", WriteMode::Upsert, &["id"]))
        .await
        .unwrap();
    sink.write_batch(&[
        json!({"id": 18446744073709551000u64}),
        json!({"id": 18446744073709550999u64}),
    ])
    .await
    .unwrap();
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM big ORDER BY id").await,
        vec!["18446744073709550999", "18446744073709551000"]
    );

    // SQL-76: upsert refuses a table with a second unique index.
    exec(
        &pool,
        "CREATE TABLE people (id INT PRIMARY KEY, email VARCHAR(50) UNIQUE, name VARCHAR(10))",
    )
    .await;
    let err = MysqlSink::new(config(&url, "people", WriteMode::Upsert, &["id"]))
        .await
        .err()
        .expect("refused");
    assert!(err.to_string().contains("(email)"), "{err}");

    // SQL-78: widening keeps NOT NULL, default and comment, and is exact.
    exec(
        &pool,
        "CREATE TABLE w (amount BIGINT NOT NULL DEFAULT 0 COMMENT 'cents')",
    )
    .await;
    exec(&pool, "INSERT INTO w VALUES (9007199254740993)").await;
    let sink = MysqlSink::new(config(&url, "w", WriteMode::Append, &[]))
        .await
        .unwrap();
    sink.evolve_schema(&SchemaEvolution {
        widenings: vec![ColumnChange {
            name: "amount".into(),
            from: Some(json!({"type": "integer"})),
            to: json!({"type": "number"}),
        }],
        ..Default::default()
    })
    .await
    .unwrap();
    let def = sqlx::query(
        "SELECT CAST(COLUMN_TYPE AS CHAR), CAST(IS_NULLABLE AS CHAR), \
         CAST(COLUMN_DEFAULT AS CHAR), CAST(COLUMN_COMMENT AS CHAR) \
         FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'w'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(def.get::<String, _>(0), "decimal(65,30)");
    assert_eq!(def.get::<String, _>(1), "NO");
    assert!(def.get::<String, _>(2).starts_with('0'));
    assert_eq!(def.get::<String, _>(3), "cents");
    assert_eq!(
        texts(
            &pool,
            "SELECT CAST(CAST(amount AS DECIMAL(20,0)) AS CHAR) FROM w"
        )
        .await,
        vec!["9007199254740993"]
    );

    // SQL-108: an overwrite keeps the target's triggers and foreign keys.
    exec(&pool, "CREATE TABLE country (code CHAR(2) PRIMARY KEY)").await;
    exec(&pool, "INSERT INTO country VALUES ('IN'), ('US')").await;
    exec(
        &pool,
        "CREATE TABLE city (id INT PRIMARY KEY, code CHAR(2), _faucet_run_id VARCHAR(64), \
         FOREIGN KEY (code) REFERENCES country (code))",
    )
    .await;
    exec(&pool, "CREATE TABLE audit (n INT)").await;
    exec(
        &pool,
        "CREATE TRIGGER city_ins AFTER INSERT ON city FOR EACH ROW INSERT INTO audit VALUES (NEW.id)",
    )
    .await;
    exec(&pool, "INSERT INTO city VALUES (1, 'IN', 'r0')").await;
    let ovw = || journaled(config(&url, "city", WriteMode::Overwrite, &[]), "r3", true);
    let sink = MysqlSink::new(ovw()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 2, "code": "US", "_faucet_run_id": "r3"})])
        .await
        .unwrap();
    MysqlSink::new(ovw())
        .await
        .unwrap()
        .commit_overwrite()
        .await
        .unwrap();
    let triggers: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_TABLE = 'city'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(triggers, 1, "the trigger survives the overwrite");
    let fks: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE TABLE_NAME = 'city'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(fks, 1, "the foreign key survives the overwrite");
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM city").await,
        vec!["2"]
    );
    let out = MysqlSink::new(ovw())
        .await
        .unwrap()
        .rollback_run("r3", &force(RollbackMode::Overwrite))
        .await
        .unwrap();
    assert!(out.applied);
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM city").await,
        vec!["1"]
    );

    // SQL-129: an overwrite of a referenced parent is refused up front.
    let err = MysqlSink::new(config(&url, "country", WriteMode::Overwrite, &[]))
        .await
        .unwrap()
        .begin_overwrite()
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("referenced by a foreign key from city"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn keyed_and_json_column_paths_of_every_write_entry_point() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    exec(&pool, "CREATE TABLE kv (id INT PRIMARY KEY, v VARCHAR(20))").await;

    let upsert = MysqlSink::new(config(&url, "kv", WriteMode::Upsert, &["id"]))
        .await
        .unwrap();
    let err = upsert
        .write_batch(&[json!({"v": "no key"})])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mysql upsert: row 0"), "{err}");
    let err = upsert
        .write_batch_idempotent(
            &[json!({"id": 1, "v": "a"}), json!({"v": "b"})],
            "s",
            &faucet_core::format_token(1),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mysql upsert: row 1"), "{err}");
    upsert
        .write_batch_idempotent(
            &[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})],
            "s",
            &faucet_core::format_token(1),
        )
        .await
        .unwrap();
    let delete = MysqlSink::new(config(&url, "kv", WriteMode::Delete, &["id"]))
        .await
        .unwrap();
    delete
        .write_batch_idempotent(&[json!({"id": 1})], "s", &faucet_core::format_token(2))
        .await
        .unwrap();
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM kv ORDER BY id").await,
        vec!["2"]
    );

    exec(&pool, "CREATE TABLE docs (data JSON)").await;
    let json_sink = MysqlSink::new(MysqlSinkConfig::new(&url, "docs").column_mapping(
        MysqlColumnMapping::Json {
            column: "data".into(),
        },
    ))
    .await
    .unwrap();
    let out = json_sink
        .write_batch_partial(&[json!({"a": 1}), json!({"b": 2})])
        .await
        .unwrap();
    assert!(out.len() == 2 && out.iter().all(Result::is_ok));
    assert_eq!(
        texts(&pool, "SELECT CAST(COUNT(*) AS CHAR) FROM docs").await,
        vec!["2"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mysql_review_862_regressions() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool");

    // H-10: a blob longer than 57 bytes (TO_BASE64 wraps at 76 characters)
    // comes back byte-for-byte from a rollback.
    exec(
        &pool,
        "CREATE TABLE blobs (id INT PRIMARY KEY, b BLOB, _faucet_run_id VARCHAR(64))",
    )
    .await;
    exec(
        &pool,
        "INSERT INTO blobs VALUES (1, REPEAT(X'00FF7A', 40), 'r0')",
    )
    .await;
    let original = texts(&pool, "SELECT HEX(b) FROM blobs").await;
    let sink = MysqlSink::new(journaled(
        config(&url, "blobs", WriteMode::Upsert, &["id"]),
        "rb",
        false,
    ))
    .await
    .unwrap();
    sink.write_batch(&[json!({"id": 1, "b": "AQ==", "_faucet_run_id": "rb"})])
        .await
        .unwrap();
    let out = sink
        .rollback_run("rb", &force(RollbackMode::Upsert))
        .await
        .unwrap();
    assert!(out.applied);
    assert_eq!(texts(&pool, "SELECT HEX(b) FROM blobs").await, original);

    // M-047: a delete of "Bob" followed by an upsert of "bob" (equal under the
    // default collation) keeps the re-inserted row.
    exec(
        &pool,
        "CREATE TABLE people (email VARCHAR(191) PRIMARY KEY, name VARCHAR(20))",
    )
    .await;
    exec(&pool, "INSERT INTO people VALUES ('Bob@x.com', 'old')").await;
    let mut c = config(&url, "people", WriteMode::Upsert, &["email"]);
    c.write.delete_marker = Some(faucet_core::DeleteMarker {
        field: "__op".into(),
        values: vec!["d".into()],
    });
    let sink = MysqlSink::new(c).await.unwrap();
    let page = [
        json!({"email": "Bob@x.com", "__op": "d"}),
        json!({"email": "bob@x.com", "__op": "u", "name": "B"}),
    ];
    sink.write_batch(&page).await.unwrap();
    assert_eq!(
        texts(&pool, "SELECT CONCAT(email, '/', name) FROM people").await,
        vec!["bob@x.com/B"]
    );
    exec(&pool, "INSERT INTO people VALUES ('Carl@x.com', 'old')").await;
    let page = [
        json!({"email": "Carl@x.com", "__op": "d"}),
        json!({"email": "carl@x.com", "__op": "u", "name": "C"}),
    ];
    let out = sink.write_batch_partial(&page).await.unwrap();
    assert!(out.iter().all(Result::is_ok));
    exec(&pool, "INSERT INTO people VALUES ('Dee@x.com', 'old')").await;
    let page = [
        json!({"email": "Dee@x.com", "__op": "d"}),
        json!({"email": "dee@x.com", "__op": "u", "name": "D"}),
    ];
    sink.write_batch_idempotent(&page, "people", &faucet_core::format_token(1))
        .await
        .unwrap();
    assert_eq!(
        texts(
            &pool,
            "SELECT CONCAT(email, '/', name) FROM people ORDER BY email"
        )
        .await,
        vec!["bob@x.com/B", "carl@x.com/C", "dee@x.com/D"]
    );

    // M-064: `binary_encoding` makes binary columns deterministic.
    exec(
        &pool,
        "CREATE TABLE tok (id INT PRIMARY KEY, t VARBINARY(64))",
    )
    .await;
    let text = MysqlSink::new(
        config(&url, "tok", WriteMode::Append, &[])
            .with_binary_encoding(faucet_sink_mysql::BinaryEncoding::Text),
    )
    .await
    .unwrap();
    text.write_batch(&[json!({"id": 1, "t": "abcd"})])
        .await
        .unwrap();
    let strict = MysqlSink::new(
        config(&url, "tok", WriteMode::Append, &[])
            .with_binary_encoding(faucet_sink_mysql::BinaryEncoding::Base64),
    )
    .await
    .unwrap();
    strict
        .write_batch(&[json!({"id": 2, "t": "AQ=="})])
        .await
        .unwrap();
    let err = strict
        .write_batch(&[json!({"id": 3, "t": "abc"})])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("not base64"), "{err}");
    assert_eq!(
        texts(&pool, "SELECT HEX(t) FROM tok ORDER BY id").await,
        vec!["61626364", "01"]
    );
    // review 868 sql 2: on the DLQ path a refused value fails only its row.
    let out = strict
        .write_batch_partial(&[json!({"id": 4, "t": "AQI="}), json!({"id": 5, "t": "abc"})])
        .await
        .unwrap();
    assert!(out[0].is_ok());
    assert!(
        out[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("not base64")
    );
    let upsert = MysqlSink::new(
        config(&url, "tok", WriteMode::Upsert, &["id"])
            .with_binary_encoding(faucet_sink_mysql::BinaryEncoding::Base64),
    )
    .await
    .unwrap();
    let out = upsert
        .write_batch_partial(&[
            json!({"id": 6, "t": "nope!"}),
            json!({"id": 7, "t": "AQI="}),
            json!({"t": "AQI="}),
        ])
        .await
        .unwrap();
    assert!(out[0].is_err() && out[1].is_ok() && out[2].is_err());
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM tok ORDER BY id").await,
        vec!["1", "2", "4", "7"]
    );

    // M-042: overwriting a self-referencing table, children before parents.
    exec(
        &pool,
        "CREATE TABLE cat (id INT PRIMARY KEY, parent_id INT, \
         CONSTRAINT fk_cat_parent FOREIGN KEY (parent_id) REFERENCES cat(id))",
    )
    .await;
    exec(&pool, "INSERT INTO cat VALUES (1, NULL), (2, 1)").await;
    let ovw = || config(&url, "cat", WriteMode::Overwrite, &[]);
    let sink = MysqlSink::new(ovw()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[
        json!({"id": 10, "parent_id": 11}),
        json!({"id": 11, "parent_id": null}),
    ])
    .await
    .unwrap();
    MysqlSink::new(ovw())
        .await
        .unwrap()
        .commit_overwrite()
        .await
        .unwrap();
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM cat ORDER BY id").await,
        vec!["10", "11"]
    );
    let sink = MysqlSink::new(ovw()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 20, "parent_id": 99})])
        .await
        .unwrap();
    let mut one_connection = ovw();
    one_connection.max_connections = 1;
    let committer = MysqlSink::new(one_connection).await.unwrap();
    let err = committer.commit_overwrite().await.unwrap_err();
    assert!(err.to_string().contains("fk_cat_parent"), "{err}");
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM cat ORDER BY id").await,
        vec!["10", "11"],
        "a broken key leaves the target as it was"
    );
    // No session the server holds, the committer's included, keeps checks off.
    let off: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM performance_schema.variables_by_thread \
         WHERE VARIABLE_NAME = 'foreign_key_checks' AND VARIABLE_VALUE <> 'ON'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(off, 0);
    drop(committer);

    // review 868 sql 4: a key to a same-named table in another database is
    // not self-referencing, and is validated against that database's table.
    exec(
        &pool,
        "CREATE DATABASE other; \
         CREATE TABLE other.dog (id INT PRIMARY KEY); \
         INSERT INTO other.dog VALUES (1), (2); \
         CREATE TABLE dog (id INT PRIMARY KEY, parent_id INT, \
           CONSTRAINT fk_dog_other FOREIGN KEY (parent_id) REFERENCES other.dog(id)); \
         INSERT INTO dog VALUES (7, 2)",
    )
    .await;
    let ovw = || config(&url, "dog", WriteMode::Overwrite, &[]);
    let sink = MysqlSink::new(ovw()).await.unwrap();
    sink.begin_overwrite().await.unwrap();
    sink.write_batch(&[json!({"id": 5, "parent_id": 1})])
        .await
        .unwrap();
    MysqlSink::new(ovw())
        .await
        .unwrap()
        .commit_overwrite()
        .await
        .unwrap();
    assert_eq!(
        texts(&pool, "SELECT CAST(id AS CHAR) FROM dog ORDER BY id").await,
        vec!["5"]
    );

    // M-065: relaxing NOT NULL keeps a BIT literal default.
    exec(
        &pool,
        "CREATE TABLE flags (id INT, flag BIT(1) NOT NULL DEFAULT b'1')",
    )
    .await;
    let sink = MysqlSink::new(config(&url, "flags", WriteMode::Append, &[]))
        .await
        .unwrap();
    sink.evolve_schema(&SchemaEvolution {
        relax_nullability: vec!["flag".into()],
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        texts(
            &pool,
            "SELECT CONCAT(CAST(IS_NULLABLE AS CHAR), '/', CAST(COLUMN_DEFAULT AS CHAR)) \
             FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'flags' AND COLUMN_NAME = 'flag'"
        )
        .await,
        vec!["YES/b'1'"]
    );
}

/// On a server whose `sql_mode` is not strict, MySQL turns an over-long
/// string into a warning and stores it truncated; the sink makes its sessions
/// strict, so the write fails instead of landing a changed value.
#[tokio::test]
async fn a_non_strict_server_still_refuses_truncation() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    exec(&pool, "SET GLOBAL sql_mode = 'NO_ENGINE_SUBSTITUTION'").await;
    exec(
        &pool,
        "CREATE TABLE lax (id BIGINT PRIMARY KEY, name VARCHAR(5), n TINYINT)",
    )
    .await;
    pool.close().await;

    let sink = MysqlSink::new(config(&url, "lax", WriteMode::Append, &[]))
        .await
        .unwrap();
    let err = sink
        .write_batch(&[json!({"id": 1, "name": "far too long"})])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Data too long"), "{err}");
    let err = sink
        .write_batch(&[json!({"id": 2, "name": "ok", "n": 100000})])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Out of range"), "{err}");

    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    let rows = texts(&pool, "SELECT CAST(COUNT(*) AS CHAR) FROM lax").await;
    assert_eq!(rows, ["0"]);
}

// R61/R62: destination admission for keyed writes.
#[tokio::test(flavor = "multi_thread")]
async fn keyed_writes_refuse_prefix_indexes_heap_tables_and_non_transactional_engines() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE prefixed (code VARCHAR(20), v INT, UNIQUE KEY (code(3)))",
    )
    .await;
    exec(&pool, "CREATE TABLE heap (id INT, v INT)").await;
    exec(
        &pool,
        "CREATE TABLE legacy (id INT PRIMARY KEY, v INT) ENGINE=MyISAM",
    )
    .await;

    let cases = [
        ("prefixed", "code", "prefix index"),
        ("heap", "id", "has none"),
        ("legacy", "id", "MyISAM"),
    ];
    for (table, key, needle) in cases {
        let err = MysqlSink::new(config(&url, table, WriteMode::Upsert, &[key]))
            .await
            .err()
            .unwrap_or_else(|| panic!("{table} should be refused"))
            .to_string();
        assert!(err.contains(needle), "{table}: {err}");
    }
    // a normal InnoDB table still works, and a created table is InnoDB
    exec(&pool, "CREATE TABLE ok (id INT PRIMARY KEY, v INT)").await;
    let sink = MysqlSink::new(config(&url, "ok", WriteMode::Upsert, &["id"]))
        .await
        .expect("ok table");
    sink.write_batch(&[json!({"id": 1, "v": 2})]).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn overwrite_refuses_a_non_transactional_target_before_staging() {
    let (_c, url) = start_mysql().await;
    let pool = sqlx::MySqlPool::connect(&url).await.expect("pool");
    exec(
        &pool,
        "CREATE TABLE old_engine (id INT PRIMARY KEY, v INT) ENGINE=MyISAM",
    )
    .await;
    let sink = MysqlSink::new(config(&url, "old_engine", WriteMode::Overwrite, &[]))
        .await
        .expect("sink");
    let err = sink.begin_overwrite().await.unwrap_err().to_string();
    assert!(err.contains("MyISAM"), "{err}");
    let staging = texts(&pool, "SHOW TABLES LIKE 'old_engine\\_\\_faucet%'").await;
    assert!(staging.is_empty(), "nothing was staged: {staging:?}");
}
